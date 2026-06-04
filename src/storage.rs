//! Файловое хранилище

use std::io::Read;
use crate::change::ChangeWithId;
use crate::dag::Dag;

/// [DEV] Адрес DAG хранилища
const DAG_FILE: &str = "dag.json";

/// [DEV] Файл с идентификатором автора
const AUTHOR_FILE: &str = "author.bin";

/// Загрузка DAG из файла
///
/// В файле хранится сериализованный вектор записей в топологическом порядке. При загрузке он
/// десериализуется, и записи добавляются в DAG.
pub fn load_dag() -> Dag {
    let mut dag = Dag::new();
    let Ok(data) = std::fs::read_to_string(DAG_FILE) else { return dag };
    let Ok(changes) = serde_json::from_str::<Vec<ChangeWithId>>(&data) else { return dag };
    for cwi in changes {
        let _ = dag.add(cwi);
    }
    dag
}

/// Сохранение DAG в файл
///
/// Записи топологически сортируются, сериализуются в json и записываются в [`DAG_FILE`]
pub fn save_dag(dag: &Dag) {
    let changes = dag.topo_sort().unwrap_or_default();
    let data = serde_json::to_string_pretty(&changes).expect("serialization failed");
    std::fs::write(DAG_FILE, data).expect("failed to write dag.json");
}

/// Загружает или генерирует постоянный идентификатор узла.
///
/// Если [`AUTHOR_FILE`], то идентификатор берётся оттуда. Если нет, то генерируется и
/// записывается в [`AUTHOR_FILE`]
pub fn load_or_create_author() -> [u8; 32] {
    if let Ok(bytes) = std::fs::read(AUTHOR_FILE) {
        if let Ok(arr) = bytes.try_into() {
            return arr;
        }
    }
    let mut author = [0u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut author))
        .expect("failed to read /dev/urandom");
    std::fs::write(AUTHOR_FILE, author).expect("failed to write author.bin");
    author
}
