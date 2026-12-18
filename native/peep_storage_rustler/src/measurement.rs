//! A sample's numeric value, kept as the integer or float it arrived as.

/// `Peep.EventHandler` drops non-numeric measurements before any backend sees
/// them, so these are the only two shapes that arrive.
#[derive(Clone, Copy)]
pub enum Measurement {
    Int(i64),
    Float(f64),
}

impl Measurement {
    /// Bucket bounds are floats, so an integer above 2^53 is bucketed as the
    /// nearest float.
    pub fn as_f64(self) -> f64 {
        match self {
            Measurement::Int(int) => int as f64,
            Measurement::Float(float) => float,
        }
    }

    /// The contribution to a distribution's sum. A float is rounded as
    /// `round/1` does, and one that does not fit in an i64 is `None` rather
    /// than saturated by `as`.
    pub fn rounded(self) -> Option<i64> {
        const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;

        match self {
            Measurement::Int(int) => Some(int),
            Measurement::Float(float) => {
                let rounded = float.round();
                (-TWO_POW_63..TWO_POW_63)
                    .contains(&rounded)
                    .then_some(rounded as i64)
            }
        }
    }
}
