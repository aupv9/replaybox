//! Core của worker: claim một event, gọi [`Sink`], lưu kết quả.

use std::time::Duration;

use postgres::Client;
use uuid::Uuid;

const CLAIM: &str = include_str!("../sql/claim.sql");
const FINISH: &str = include_str!("../sql/finish.sql");

/// Lỗi được lưu lần thứ `MAX_FAILURES` chuyển event sang dead.
const MAX_FAILURES: i32 = 6;

/// Đích nhận event.
pub trait Sink {
    /// Trả `true` chỉ khi đích đã ghi nhận bền vững. Mọi trường hợp khác, kể cả
    /// timeout, trả `false`. Cùng một `id` có thể được giao nhiều lần.
    fn deliver(&mut self, id: Uuid, envelope: &str) -> bool;
}

/// Kết quả của một [`tick`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Không có event nào đủ điều kiện.
    Idle,
    Delivered(Uuid),
    /// Đã lưu lỗi, event sẽ được thử lại sau khoảng chờ này.
    Retry(Uuid, Duration),
    /// Đã lưu lỗi cuối cùng, event chặn key cho đến khi được replay.
    Dead(Uuid),
    /// Lease đã hết hạn hoặc thuộc về worker khác, kết quả không được lưu.
    LostLease(Uuid),
}

/// Khoảng chờ sau một lỗi mới, với `failures` là số lỗi đã lưu trước đó.
/// `None` nghĩa là hết lượt thử.
fn retry_delay(failures: i32) -> Option<Duration> {
    (failures + 1 < MAX_FAILURES).then(|| Duration::from_secs(1 << failures))
}

/// Xử lý tối đa một event. Claim được commit trước khi gọi `sink`, nên không giữ
/// row lock trong lúc chờ mạng.
pub fn tick(db: &mut Client, sink: &mut impl Sink) -> Result<Outcome, postgres::Error> {
    let Some(row) = db.query_opt(CLAIM, &[])? else {
        return Ok(Outcome::Idle);
    };
    let id: Uuid = row.get("id");
    let token: Uuid = row.get("token");
    let failures: i32 = row.get("failures");
    let envelope: &str = row.get("envelope");

    let (state, delay, outcome) = if sink.deliver(id, envelope) {
        ("done", Duration::ZERO, Outcome::Delivered(id))
    } else if let Some(delay) = retry_delay(failures) {
        ("ready", delay, Outcome::Retry(id, delay))
    } else {
        ("dead", Duration::ZERO, Outcome::Dead(id))
    };

    let updated = db.execute(FINISH, &[&id, &token, &state, &delay.as_secs_f64()])?;
    Ok(if updated == 1 {
        outcome
    } else {
        Outcome::LostLease(id)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_five_failures_back_off_exponentially() {
        let delays: Vec<_> = (0..5).map(|n| retry_delay(n).unwrap().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16]);
    }

    #[test]
    fn sixth_failure_is_final() {
        assert_eq!(retry_delay(5), None);
    }
}
