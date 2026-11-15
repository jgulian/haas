mod first_end_address;
mod open_stream;

use sqlx::Type;

pub use first_end_address::first_end_address;
pub use open_stream::open_stream;

#[derive(Debug, PartialEq)]
pub struct StreamFull;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "stream_side", rename_all = "lowercase")]
pub enum StreamSide {
    First,
    Second,
}
