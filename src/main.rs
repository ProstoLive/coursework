pub mod cid;
pub mod change;
pub mod dag;
pub mod state;
pub mod proto;
pub mod transport;
pub mod sync;
pub mod storage;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::{Mutex, mpsc};

use change::{ChangeWithId, Operation};
use proto::treechange::tree_sync_content_value::Value;
use proto::treechange::TreeSyncMessage;
use storage::{load_dag, load_or_create_author, save_dag};
use sync::{sync_initiate, sync_respond};
use transport::{DirectTransport, SyncTransport};

/// Общий [`dag::Dag`] в рамках одного процесса.
///
/// В случае, когда пользователь изменяет локальный [`dag::Dag`](Dag) и одновременно приходит изменение
/// от удалённого [`dag::Dag`](Dag), требуется обеспечить владение над локальным [`dag::Dag`](Dag) 
/// между несколькими задачами (через [`Arc`]), а также предотвратить race condition (через [`Mutex`])
type SharedDag = Arc<Mutex<dag::Dag>>;

/// Отправляющий конец канала передачи сообщения из `stdin` в TCP канал.
///
/// Хранится в [`Peers`]. Данный канал существует для того, чтобы передать пользовательский ввод
/// (сообщение) из `stdin` в [`peer_task()`]
type PeerTx = mpsc::Sender<TreeSyncMessage>;

/// Список активных peer-ов.
///
/// В [`HashMap`] хранится идентификатор peer-а и его отправитель.
/// [`Arc<Mutex>`] используется для предотвращения race condition и обеспечения владения над
/// структурой между несколькими задачами (добавление, удаление и чтение peer-ов для рассылки).
///
/// Для каждого daemon своя таблица пиров с собственными локальными уникальными идентификаторами
/// подключения.
type Peers = Arc<Mutex<HashMap<usize, PeerTx>>>;

/// Атомарный монотонно возрастающий счётчик подключений.
///
/// Требуется для выдачи локального уникального идентификатора подключения в таблице [`Peers`].
static PEER_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Список доступных команд
const USAGE: &str = "\
Usage:
  coursework listen  <port>           — принять входящую синхронизацию (одноразово)
  coursework connect <host:port>      — подключиться к пиру и синхронизировать (одноразово)
  coursework set     <key> <value>    — добавить изменение в локальный DAG
  coursework delete  <key>            — добавить удаление ключа
  coursework state                    — показать текущее состояние
  coursework daemon  <port>           — запустить daemon с live-синхронизацией
";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();

    match args.as_slice() {

        [cmd, port] if cmd == "listen" => {
            let addr = format!("0.0.0.0:{port}");
            let listener = tokio::net::TcpListener::bind(&addr).await
                .unwrap_or_else(|e| panic!("cannot bind {addr}: {e}"));
            println!("Ожидание подключения на {addr} …");

            let (stream, peer) = listener.accept().await.expect("accept failed");
            println!("Подключился пир: {peer}");

            let mut dag = load_dag();
            let mut t = DirectTransport::new(stream);
            sync_respond(&mut dag, &mut t).await.expect("sync failed");
            save_dag(&dag);

            print_state(&dag);
        }

        [cmd, addr] if cmd == "connect" => {
            let stream = tokio::net::TcpStream::connect(addr).await
                .unwrap_or_else(|e| panic!("cannot connect to {addr}: {e}"));
            println!("Подключились к {addr}");

            let mut dag = load_dag();
            let mut t = DirectTransport::new(stream);
            sync_initiate(&mut dag, &mut t).await.expect("sync failed");
            save_dag(&dag);

            print_state(&dag);
        }

        [cmd, key, value] if cmd == "set" => {
            let author = load_or_create_author();
            let mut dag = load_dag();
            let timestamp = unix_now();
            let heads: Vec<_> = dag.heads().iter().copied().collect();
            let cwi = ChangeWithId::new(
                heads,
                &Operation::Set { key: key.clone(), value: value.clone(), timestamp },
                author,
            );
            dag.add(cwi).expect("failed to add change");
            save_dag(&dag);
            println!("Добавлено: {key} = {value} (ts={timestamp})");
        }

        [cmd, key] if cmd == "delete" => {
            let author = load_or_create_author();
            let mut dag = load_dag();
            let timestamp = unix_now();
            let heads: Vec<_> = dag.heads().iter().copied().collect();
            let cwi = ChangeWithId::new(
                heads,
                &Operation::Delete { key: key.clone(), timestamp },
                author,
            );
            dag.add(cwi).expect("failed to add change");
            save_dag(&dag);
            println!("Удалено: {key} (ts={timestamp})");
        }

        [cmd] if cmd == "state" => {
            let dag = load_dag();
            print_state(&dag);
        }

        [cmd, port] if cmd == "daemon" => {
            daemon_main(port).await;
        }

        _ => {
            eprint!("{USAGE}");
            std::process::exit(1);
        }
    }
}


/// Запуск daemon для синхронизации в реальном времени
///
/// Запускает фоновый процесс приёма соединений (для подключения сторонних клиентов) и процесс
/// приёма пользовательских команд.
async fn daemon_main(port: &str) {
    let port: u16 = port.parse().unwrap_or_else(|_| panic!("invalid port: {port}"));
    let dag: SharedDag = Arc::new(Mutex::new(load_dag()));
    let peers: Peers = Arc::new(Mutex::new(HashMap::new()));
    let author = load_or_create_author();

    // Фоновый процесс приёма соединений
    {
        let dag = dag.clone();
        let peers = peers.clone();
        tokio::spawn(async move {
            accept_loop(port, dag, peers).await;
        });
    }

    println!("Daemon запущен на порту {port}.");
    println!("Команды: set <key> <value> | delete <key> | state | connect <host:port> | quit");

    // Процесс приёма пользовательских команд
    stdin_loop(dag, peers, author).await;
}

/// Запуск фонового процесса приёма соединений
async fn accept_loop(port: u16, dag: SharedDag, peers: Peers) {
    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await
        .unwrap_or_else(|e| panic!("cannot bind {addr}: {e}"));

    // Ожидание подключения
    loop {
        let (stream, peer_addr) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => { eprintln!("accept error: {e}"); continue; }
        };

        // При новом подключении выделяем идентификатор peer-у, копируем указатели на dag и peers
        // внутрь процесса
        let peer_id = PEER_COUNTER.fetch_add(1, Ordering::SeqCst);
        let dag = dag.clone();
        let peers = peers.clone();

        // Создаем задачу первичной синхронизации.
        tokio::spawn(async move {
            println!("\n[пир {peer_addr} подключился]");
            let mut transport = DirectTransport::new(stream);

            // Синхронизируем Dag, сохраняем в файловое хранилище
            {
                let mut dag_guard = dag.lock().await;
                if let Err(e) = sync_respond(&mut *dag_guard, &mut transport).await {
                    eprintln!("sync error: {e}");
                    return;
                }
                save_dag(&dag_guard);
                print_state(&dag_guard);
            }

            // Создаём канал передачи 
            let (tx, rx) = mpsc::channel(64);
            peers.lock().await.insert(peer_id, tx);

            // Начинаем слушать данный канал
            peer_task(transport, dag, peers, peer_id, peer_addr.to_string(), rx).await;
        });
    }
}

/// Функция, запускающая задачу, обслуживающую одно live-соединение.
///
/// Работает в обе стороны:
/// - Если сообщение пришло по TCP, то оно десериализуется и применяется к [`dag::Dag`](Dag)
/// - Если сообщение пришло по mpsc каналу (т.е. из `stdin`), то оно рассылается всем активным peer-ам, подключенным в данный момент к daemon
async fn peer_task(
    mut transport: DirectTransport,
    dag: SharedDag,
    peers: Peers,
    peer_id: usize,
    peer_addr: String,
    mut rx: mpsc::Receiver<TreeSyncMessage>,
) {
    loop {
        tokio::select! {

            // Если приходит сообщение от удалённого peer-а.
            // Десериализует в TreeSyncMessage, проверяет, что это HeadUpdate и
            // применяет его к локальному Dag
            result = transport.recv() => {
                match result {
                    Ok(msg) => {
                        if let Some(content) = msg.content {
                            if let Some(Value::HeadUpdate(update)) = content.value {
                                let mut dag_guard = dag.lock().await;
                                match sync::apply_head_update(&mut dag_guard, &update) {
                                    Ok(()) => {
                                        save_dag(&dag_guard);
                                        for raw in &update.changes {
                                            if let Ok(cwi) = sync::proto_to_cwi(raw) {
                                                print_peer_change(&peer_addr, &cwi);
                                            }
                                        }
                                    }
                                    Err(e) => eprintln!("apply_head_update error: {e:?}"),
                                }
                            }
                        }
                    }
                    Err(_) => break,
                }
            }

            // Если сообщение приходит через mpsc канал, то отправляем его по TCP.
            Some(msg) = rx.recv() => {
                if transport.send(&msg).await.is_err() {
                    break;
                }
            }
        }
    }

    // В случае прерывания цикла, удаляем из списка активных peer-ов данное подключение
    peers.lock().await.remove(&peer_id);
    println!("\n[пир {peer_addr} отключился]");
}

/// Функция, запускающая задачу, принимающую пользовательские команды из [`stdin`]
async fn stdin_loop(dag: SharedDag, peers: Peers, author: [u8; 32]) {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();

    loop {
        {
            use std::io::Write;
            print!("> ");
            std::io::stdout().flush().ok();
        }

        // Чтение строк из [`stdin`]
        let line = match lines.next_line().await {
            Ok(Some(l)) => l,
            _ => break,
        };

        // Разбиение строки на 3 части (достаточно при текущих командах)
        let parts: Vec<&str> = line.trim().splitn(3, ' ').collect();

        match parts.as_slice() {

            // Команда "Set"
            ["set", key, value] => {
                let msg = {
                    let mut dag_guard = dag.lock().await;
                    let heads: Vec<_> = dag_guard.heads().iter().copied().collect();
                    let timestamp = unix_now();
                    let cwi = ChangeWithId::new(
                        heads,
                        &Operation::Set { key: key.to_string(), value: value.to_string(), timestamp },
                        author,
                    );
                    dag_guard.add(cwi.clone()).expect("failed to add change");
                    save_dag(&dag_guard);
                    let msg = sync::make_head_update(&cwi, &dag_guard);
                    println!("Добавлено: {key} = {value} (ts={timestamp})", timestamp = unix_now());
                    msg
                };

                // Изменение рассылается всем подключенным peer-ам
                broadcast(&peers, msg).await;
            }

            // Команда "Delete"
            ["delete", key] => {
                let msg = {
                    let mut dag_guard = dag.lock().await;
                    let heads: Vec<_> = dag_guard.heads().iter().copied().collect();
                    let timestamp = unix_now();
                    let cwi = ChangeWithId::new(
                        heads,
                        &Operation::Delete { key: key.to_string(), timestamp },
                        author,
                    );
                    dag_guard.add(cwi.clone()).expect("failed to add change");
                    save_dag(&dag_guard);
                    let msg = sync::make_head_update(&cwi, &dag_guard);
                    println!("Удалено: {key} (ts={timestamp})", timestamp = unix_now());
                    msg
                };

                // Изменение рассылается всем подключенным peer-ам
                broadcast(&peers, msg).await;
            }

            // Команда "State" --- вывод текущего полного состояния
            ["state"] => {
                let dag_guard = dag.lock().await;
                print_state(&dag_guard);
            }

            // Подключение к daemon для live-режима
            ["connect", addr] => {
                let addr = addr.to_string();
                let dag = dag.clone();
                let peers = peers.clone();
                tokio::spawn(async move {
                    do_connect(addr, dag, peers).await;
                });
            }

            ["quit"] | ["exit"] => break,

            [""] => {}

            _ => println!("Команды: set <key> <value> | delete <key> | state | connect <host:port> | quit"),
        }
    }
}

/// Функция подключения к daemon удаленного peer-а
async fn do_connect(addr: String, dag: SharedDag, peers: Peers) {
    let stream = match tokio::net::TcpStream::connect(&addr).await {
        Ok(s) => s,
        Err(e) => { eprintln!("cannot connect to {addr}: {e}"); return; }
    };

    // Оборачиваем TCP-поток в транспорт, чтобы принимать protobuf сообщения
    let mut transport = DirectTransport::new(stream);

    // Полная синхронизация с удаленным peer-ом
    {
        let mut dag_guard = dag.lock().await;
        if let Err(e) = sync_initiate(&mut *dag_guard, &mut transport).await {
            eprintln!("sync error: {e}");
            return;
        }
        save_dag(&dag_guard);
        println!("Синхронизировались с {addr}");
        print_state(&dag_guard);
    }

    // Выдаем уникальный идентификатор для таблицы
    let peer_id = PEER_COUNTER.fetch_add(1, Ordering::SeqCst);
    
    // Создаем mpsc канал для передачи сообщений пользователя
    let (tx, rx) = mpsc::channel(64);

    // Добавляем новый пир в таблицу
    peers.lock().await.insert(peer_id, tx);

    // Запускаем задачу обслуживания соединения
    peer_task(transport, dag, peers, peer_id, addr, rx).await;
}


/// Рассылка сообщения всем активным peer-ам.
///
/// В процессе отправки также проверяем peer-ы с закрытыми каналами и удаляем их из списка активных
async fn broadcast(peers: &Peers, msg: TreeSyncMessage) {

    // Мьютекс держится только на время копирования, т.к. [`peer_task()`] также обращается к
    // [`Peers`]
    let senders: Vec<(usize, PeerTx)> = peers.lock().await
        .iter()
        .map(|(&id, tx)| (id, tx.clone()))
        .collect();

    let mut dead = vec![];
    for (id, tx) in senders {
        if tx.send(msg.clone()).await.is_err() {
            dead.push(id);
        }
    }

    if !dead.is_empty() {
        let mut peers_guard = peers.lock().await;
        for id in dead {
            peers_guard.remove(&id);
        }
    }
}

/// Вывод изменения в консоль
fn print_peer_change(peer_addr: &str, cwi: &ChangeWithId) {
    if let Ok(op) = serde_json::from_slice::<Operation>(&cwi.change.payload) {
        match op {
            Operation::Set { key, value, .. } => println!("\n[пир {peer_addr}] {key} = {value}"),
            Operation::Delete { key, .. } => println!("\n[пир {peer_addr}] удалено: {key}"),
        }
    }
}


/// Вывод полного state в консоль
fn print_state(dag: &dag::Dag) {
    let state = dag.materialize().expect("cycle in DAG");
    let snap = state.snapshot();
    if snap.is_empty() {
        println!("(пусто)");
    } else {
        let mut pairs: Vec<_> = snap.iter().collect();
        pairs.sort_by_key(|(k, _)| k.as_str());
        for (k, (v, ts)) in pairs {
            println!("  {k} = {v}  (ts={ts})");
        }
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
