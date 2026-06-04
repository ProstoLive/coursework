//! Подключение proto-файлов any-sync. 
//!
//! build.rs во время сборки проекта запускает prost-build, генерирующий rust-структуры из
//! proto-файла proto/treechange.proto, хранящего protobuf формат сообщений, использующихся в any-sync. 
//! Генерируемые структуры имеют методы для (де)сериализации сообщений

pub mod treechange {
    include!(concat!(env!("OUT_DIR"), "/treechange.rs"));
}
