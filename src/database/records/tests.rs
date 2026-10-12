use super::*;

#[test]
fn a_sequence_index_round_trips_through_its_column() {
    for value in [0, 1, i64::MAX] {
        assert_eq!(SequenceIndex::from_sql(value).to_sql(), value);
    }
    assert_eq!(SequenceIndex(4).next(), SequenceIndex(5));
}

#[test]
#[should_panic(expected = "never negative")]
fn a_negative_stored_sequence_index_breaks_an_invariant() {
    SequenceIndex::from_sql(-1);
}

#[test]
#[should_panic(expected = "fits in a BIGINT")]
fn a_sequence_index_past_a_bigint_breaks_an_invariant() {
    SequenceIndex(u64::MAX).to_sql();
}
