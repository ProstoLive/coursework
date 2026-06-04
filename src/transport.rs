//! Протокол передачи данных
//!
//! В данной реализации используется TCP, в отличие от any-sync, использующий DRPC. Обусловлено это
//! тем, что библиотек, реализующих протокол DRPC на Rust на данный момент нет. Написание
//! собственной библиотеки не имеет никакого смысла, так как это трудоёмкая работа, не относящаяся
//! к теме курсовой работы.
//!
//! btw, DRPC работает поверх TCP.

use async_trait::async_trait;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::proto::treechange::TreeSyncMessage;

/// Ошибка передачи данных
#[derive(Debug)]
pub enum TransportError {

    /// Разрыв соединения
    Io(std::io::Error),

    /// Ошибка десериализации сообщения
    Decode(prost::DecodeError),

    /// Слишком большое сообщение (несоблюдение формата)
    MessageTooLarge(usize),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io: {e}"),
            Self::Decode(e) => write!(f, "decode: {e}"),
            Self::MessageTooLarge(n) => write!(f, "message too large: {n} bytes"),
        }
    }
}

/// Преобразование [`io::Error`] в ['TransportError']
impl From<std::io::Error> for TransportError {
    fn from(e: std::io::Error) -> Self { Self::Io(e) }
}

/// Преобразование [`prost::DecodeError`] в [`TransportError`]
impl From<prost::DecodeError> for TransportError {
    fn from(e: prost::DecodeError) -> Self { Self::Decode(e) }
}

/// Трейт транспортировки сообщений
///
/// Описывает методы для отправки/получения сообщений по абстрактному каналу
#[async_trait]
pub trait SyncTransport: Send {
    async fn send(&mut self, msg: &TreeSyncMessage) -> Result<(), TransportError>;
    async fn recv(&mut self) -> Result<TreeSyncMessage, TransportError>;
}

/// Размер сообщения 
const MAX_MSG_SIZE: usize = 4 * 1024 * 1024;

/// Реализация транспорта по TCP
///
/// Выбран формат length-prefix framing: перед сообщением идёт 4 байта длины сообщения. Такой же
/// формат используется в any-sync.
pub struct DirectTransport {
    stream: TcpStream,
}

impl DirectTransport {
    pub fn new(stream: TcpStream) -> Self {
        Self { stream }
    }
}

#[async_trait]
impl SyncTransport for DirectTransport {

    /// Отправка сообщения
    async fn send(&mut self, msg: &TreeSyncMessage) -> Result<(), TransportError> {
        
        // Сериализация [`TreeSyncMessage`] в protobuf
        let bytes = msg.encode_to_vec();

        // Запись длины сообщения в первых 4 байтах
        self.stream.write_all(&(bytes.len() as u32).to_le_bytes()).await?;

        // Само сообщение
        self.stream.write_all(&bytes).await?;
        Ok(())
    }

    /// Получение сообщения
    async fn recv(&mut self) -> Result<TreeSyncMessage, TransportError> {
        
        // 4 первых байта
        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).await?;
        
        // Декодирование длины сообщения из 4 байт
        let len = u32::from_le_bytes(len_buf) as usize;
        if len > MAX_MSG_SIZE {
            return Err(TransportError::MessageTooLarge(len));
        }

        // Чтение
        let mut buf = vec![0u8; len];
        self.stream.read_exact(&mut buf).await?;

        // Десериализация в [`TreeSyncMessage`]
        Ok(TreeSyncMessage::decode(buf.as_slice())?)
    }
}
