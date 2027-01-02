use super::*;

const RATE: Rate = Rate { most: 10, each_second: 2 };

#[test]
fn a_meter_refuses_once_all_is_taken_and_gives_back_with_time() {
    let mut meter = Meter::full(100);
    for _ in 0..10 {
        meter.take(100, 1, RATE).unwrap();
    }
    assert_eq!(meter.take(100, 1, RATE), Err(1));
    meter.take(101, 1, RATE).unwrap();
    meter.take(101, 1, RATE).unwrap();
    assert_eq!(meter.take(101, 1, RATE), Err(1));
}

/// A download larger than what is left goes out whole, and the next one waits
/// until the meter gave it back.
#[test]
fn the_last_one_may_take_more_than_is_left() {
    let mut meter = Meter::full(0);
    meter.take(0, 9, RATE).unwrap();
    meter.take(0, 100, RATE).unwrap();
    assert_eq!(meter.take(0, 1, RATE), Err(50));
    assert_eq!(meter.take(49, 1, RATE), Err(1));
    meter.take(50, 1, RATE).unwrap();
}

/// A clock that is set back gives nothing back twice.
#[test]
fn an_earlier_time_gives_nothing_back() {
    let mut meter = Meter::full(100);
    meter.take(100, 10, RATE).unwrap();
    assert_eq!(meter.take(90, 1, RATE), Err(1));
    assert_eq!(meter.take(100, 1, RATE), Err(1));
}
