//! Структура, хранящая данные об изменении объекта

use crate::cid::{Cid, compute_cid};

/// Операции над key-value хранилищем.
/// 
/// timestamp используется для LWW-разрешения конкурентных операций.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub enum Operation {
    Set {
        key: String,
        value: String,
        timestamp: u64,
    },
    Delete {
        key: String,
        timestamp: u64,
    },
}

/// Атомарная структура, хранящая данные об изменении объекта
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Change {
    
    /// Вектор из [`Cid`] предыдущих версий данной записи
    pub prev_ids: Vec<Cid>,

    /// Сериализованная [`Operation`]
    pub payload: Vec<u8>,  
    
    /// Публичный ключ автора ed25519. 
    /// 
    /// Используется для проверки [`Change::signature`]
    pub author: [u8; 32],

    /// Подпись приватным ключом.
    ///
    /// # TODO
    /// Не реализовано.
    ///
    /// При создании записи, автор подписывает приватным ключом содержимое записи, получая
    /// 64-байтную подпись. Получатель, имея публичный ключ автора записи, может проверить
    /// подлинность данной подписи, однозначно верифицируя автора.
    pub signature: Vec<u8>, 
}

/// Обёртка над [`Change`], хранящая в себе её [`Cid`]
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct ChangeWithId {
    pub id: Cid,
    pub change: Change,
}

impl ChangeWithId {
    pub fn new(prev_ids: Vec<Cid>, op: &Operation, author: [u8; 32]) -> Self {
        let payload = serde_json::to_vec(op).expect("serialization never fails for Operation");
        let id = compute_cid(&prev_ids, &payload, &author);
        ChangeWithId {
            id,
            change: Change {
                prev_ids,
                payload,
                author,
                signature: vec![],
            },
        }
    }
}
