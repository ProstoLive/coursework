//! Протокол синхронизации

use std::collections::HashSet;

use prost::Message;

use crate::change::{Change, ChangeWithId};
use crate::cid::Cid;
use crate::dag::{Dag, DagError};
use crate::proto::treechange::{
    tree_sync_content_value::Value, RawTreeChange, RawTreeChangeWithId, TreeChange,
    TreeFullSyncRequest, TreeFullSyncResponse, TreeHeadUpdate, TreeSyncContentValue, TreeSyncMessage,
};
use crate::transport::{SyncTransport, TransportError};

// --- Ошибки ---

#[derive(Debug)]
pub enum SyncError {
    Transport(TransportError),
    Dag(DagError),
    Hex(hex::FromHexError),
    Decode(prost::DecodeError),
    InvalidByteLength { expected: usize, got: usize },
    UnexpectedMessage,
    PeerError(String),
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl From<TransportError> for SyncError {
    fn from(e: TransportError) -> Self { Self::Transport(e) }
}
impl From<DagError> for SyncError {
    fn from(e: DagError) -> Self { Self::Dag(e) }
}
impl From<hex::FromHexError> for SyncError {
    fn from(e: hex::FromHexError) -> Self { Self::Hex(e) }
}
impl From<prost::DecodeError> for SyncError {
    fn from(e: prost::DecodeError) -> Self { Self::Decode(e) }
}

/// Конвертация [`Cid`] в [`String`]
fn cid_to_str(cid: &Cid) -> String {
    hex::encode(cid.as_bytes())
}

/// Конвертация [`String`] в [`Cid`]
fn str_to_cid(s: &str) -> Result<Cid, SyncError> {
    let bytes: Vec<u8> = hex::decode(s)?;
    let arr: [u8; 32] = bytes.try_into().map_err(|v: Vec<u8>| {
        SyncError::InvalidByteLength { expected: 32, got: v.len() }
    })?;
    Ok(Cid::from_bytes(arr))
}

/// Сериализация [`ChangeWithId`] в proto-структуру для отправки.
///
/// [`ChangeWithId`] сериализуется в [`TreeChange`] --- proto-тип для передачи по сети.
/// [`TreeChange`] сериализуется в [`RawTreeChange`] --- proto-тип с сериализованным содержимым
/// [`TreeChange`], подписанным с помощью [`ChangeWithId::signature`].
/// [`RawTreeChange`] сериализуется в [`RawTreeChangeWithId`] --- proto-тип c [`Cid`]
///
/// Формат вложенности заимствован из any-sync.
pub fn cwi_to_proto(cwi: &ChangeWithId) -> RawTreeChangeWithId {
    let tree_change = TreeChange {
        tree_head_ids: cwi.change.prev_ids.iter().map(cid_to_str).collect(),
        changes_data: cwi.change.payload.clone(),
        identity: cwi.change.author.to_vec(),
        ..Default::default()
    };
    let raw_change = RawTreeChange {
        payload: tree_change.encode_to_vec(),
        signature: cwi.change.signature.clone(),
    };
    RawTreeChangeWithId {
        raw_change: raw_change.encode_to_vec(),
        id: cid_to_str(&cwi.id),
    }
}

/// Десериализация proto-структуры в [`ChangeWithId`].
///
/// Функция, обратная [`cwi_to_proto()`]
pub fn proto_to_cwi(raw: &RawTreeChangeWithId) -> Result<ChangeWithId, SyncError> {
    let id = str_to_cid(&raw.id)?;
    let raw_change = RawTreeChange::decode(raw.raw_change.as_slice())?;
    let tree_change = TreeChange::decode(raw_change.payload.as_slice())?;

    let prev_ids = tree_change.tree_head_ids.iter()
        .map(|s| str_to_cid(s))
        .collect::<Result<Vec<Cid>, SyncError>>()?;

    let author: [u8; 32] = tree_change.identity.try_into().map_err(|v: Vec<u8>| {
        SyncError::InvalidByteLength { expected: 32, got: v.len() }
    })?;

    Ok(ChangeWithId {
        id,
        change: Change {
            prev_ids,
            payload: tree_change.changes_data,
            author,
            signature: raw_change.signature,
        },
    })
}

/// Оборачивает сообщение в [`TreeSyncMessage`]
///
/// Под сообщением подразумевается один из типов protobuf-сообщений из [`Value`]
fn make_msg(value: Value) -> TreeSyncMessage {
    TreeSyncMessage {
        content: Some(TreeSyncContentValue { value: Some(value) }),
        root_change: None,
    }
}

/// Извлекает сообщение из [`TreeSyncMessage`]
fn extract_value(msg: TreeSyncMessage) -> Result<Value, SyncError> {
    msg.content
        .and_then(|c| c.value)
        .ok_or(SyncError::UnexpectedMessage)
}

/// Конвертирует [`HashSet<Cid>`] в [`Vec<String>`]
fn heads_to_strings(dag: &Dag) -> Vec<String> {
    dag.heads().iter().map(cid_to_str).collect()
}

/// Применяет массив proto-сообщений к DAG.
fn apply_changes(dag: &mut Dag, changes: &[RawTreeChangeWithId]) -> Result<(), SyncError> {
    for raw in changes {
        match dag.add(proto_to_cwi(raw)?) {
            Ok(()) => {}
            Err(DagError::DuplicateChange) => {}
            Err(e) => return Err(SyncError::Dag(e)),
        }
    }
    Ok(())
}

/// Инициировать полную синхронизацию 
///
/// 1. Отправляет protobuf-сообщение [`FullSyncRequest`], содержащее информацию о текущих
///    вершинах DAG
/// 2. Принимает ответ [`FullSyncResponse`] от peer-а, содержащий информацию о вершинах удалённого
///    DAG, а также узлах графа, которые отсутствуют в локальном. Добавляет недостающие узлы в
///    граф с помощью [`apply_changes()`]. 
/// 3. Отправляет ответ [`FullSyncResponse`], содержащий информацию об обновлённых вершинах DAG, а также об
///    узлах графа, которые отсутствуют в удалённом графе. 
pub async fn sync_initiate(
    dag: &mut Dag,
    transport: &mut impl SyncTransport,
) -> Result<(), SyncError> {

    // Отправляет по каналу связи сообщение с текущими вершинами.
    // 
    // Поле snapshot_path не используется в текущей реализации, однако присутствует в протоколе any-sync.
    // Оно нужно для того, чтобы не передавать весь граф целиком, а лишь снапшот на определённый
    // момент в случае, если граф слишком велик.
    transport.send(&make_msg(Value::FullSyncRequest(TreeFullSyncRequest {
        heads: heads_to_strings(dag),
        changes: vec![],
        snapshot_path: vec![],
    }))).await?;

    // Ожидание ответа
    let Value::FullSyncResponse(resp) = extract_value(transport.recv().await?)? else {
        return Err(SyncError::UnexpectedMessage);
    };

    // Получение голов удаленного графа
    let their_heads: HashSet<Cid> = resp.heads.iter()
        .map(|s| str_to_cid(s))
        .collect::<Result<_, _>>()?;

    // Добавление отсутствующих узлов в граф
    apply_changes(dag, &resp.changes)?;

    // Отправка недостающих узлов в удаленном графе
    let missing = dag.missing(&their_heads)?;
    transport.send(&make_msg(Value::FullSyncResponse(TreeFullSyncResponse {
        heads: heads_to_strings(dag),
        changes: missing.iter().map(cwi_to_proto).collect(),
        snapshot_path: vec![],
    }))).await?;

    Ok(())
}

/// Обработать полную синхронизацию
///
/// 1. Ожидает [`FullSyncRequest`] от peer-а, содержащий информацию о вершинах удалённого графа.
/// 2. Отправляет [`FullSyncResponse`], содержащий информацию о вершинах локального графа, а также
///    об узлах графа, отсутствующих в удалённом.
/// 3. Ожидает [`FullSyncResponse`], содержащий информацию об обновленных вершинах удаленного
///    графа, а также об узлаха графа, отсутствующих в локальном. Добавляет недостающие узлы в граф
///    с помощью [`apply_changes()`]
pub async fn sync_respond(
    dag: &mut Dag,
    transport: &mut impl SyncTransport,
) -> Result<(), SyncError> {

    // Ожидание запроса.
    let Value::FullSyncRequest(req) = extract_value(transport.recv().await?)? else {
        return Err(SyncError::UnexpectedMessage);
    };

    // Получение вершин удаленного графа
    let their_heads: HashSet<Cid> = req.heads.iter()
        .map(|s| str_to_cid(s))
        .collect::<Result<_, _>>()?;

    // Отправка текущих локальных вершин графа, а также недостающих узлов в удаленном графе 
    let missing = dag.missing(&their_heads)?;
    transport.send(&make_msg(Value::FullSyncResponse(TreeFullSyncResponse {
        heads: heads_to_strings(dag),
        changes: missing.iter().map(cwi_to_proto).collect(),
        snapshot_path: vec![],
    }))).await?;

    // Получение обновленных вершин удаленного графа и недостающих узлов в локальном графе
    let Value::FullSyncResponse(resp) = extract_value(transport.recv().await?)? else {
        return Err(SyncError::UnexpectedMessage);
    };

    // Добавление недостающих узлов в локальный граф.
    apply_changes(dag, &resp.changes)?;

    Ok(())
}

/// Формирует [`TreeHeadUpdate`] с одним новым изменением.
pub fn make_head_update(cwi: &ChangeWithId, dag: &Dag) -> TreeSyncMessage {
    make_msg(Value::HeadUpdate(TreeHeadUpdate {
        heads: heads_to_strings(dag),
        changes: vec![cwi_to_proto(cwi)],
        snapshot_path: vec![],
    }))
}

/// Применяет входящий [`TreeHeadUpdate`] к DAG.
pub fn apply_head_update(dag: &mut Dag, update: &TreeHeadUpdate) -> Result<(), SyncError> {
    apply_changes(dag, &update.changes)
}
