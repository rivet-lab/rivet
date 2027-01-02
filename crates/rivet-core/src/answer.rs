//! What an engine answers about a user's object: proven with its evidence, refuted by a named cause, or not known (ADR-0047).

/// The answer to one question about an object; `P` is what a yes hands on and `C` the causes of a no, an enum of the question's own. What it says is read only through [`Answer::settle`].
#[must_use = "an answer nobody settles refuses nothing"]
#[derive(Clone)]
pub struct Answer<P, C>(Said<P, C>);

/// The three things an answer can say.
#[derive(Clone)]
enum Said<P, C> {
    Proven(Proven<P>),
    Refuted(C),
    Unknown(Why),
}

/// A value together with what proves it; there is none without [`Evidence`].
#[must_use = "an unread proof decides nothing"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proven<P> {
    value: P,
    by: Evidence,
}

/// What an engine rests a proof on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    /// The server's catalog, or its description of the statement, says so.
    Catalog,
    /// The server was asked about the rows of this object.
    Rows,
    /// It holds of every object of this kind on the engine.
    Fact(Fact),
}

/// What holds of an engine whatever the object, each one walked by a live test on a real server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fact {
    /// The server sorts a column of the type by the relation it compares it with a stored value by.
    SortsAsItCompares,
}

/// Why an engine cannot say; a question that failed is an `Err`, never this.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Why {
    /// The server does not say, or what it says is not of this object.
    NotSaid,
    /// The engine's table of cases has no row for this one, named here.
    NotListed(String),
}

/// What stands against going on: the cause of a no, or that nobody knows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum No<C> {
    Cause(C),
    NotKnown(Why),
}

impl<P> Proven<P> {
    /// What proves the value.
    pub fn evidence(&self) -> Evidence {
        self.by
    }

    /// The proven value.
    pub fn into_value(self) -> P {
        self.value
    }
}

impl<P, C> Answer<P, C> {
    /// Yes: `value`, proven by `by`.
    pub fn proven(value: P, by: Evidence) -> Self {
        Self(Said::Proven(Proven { value, by }))
    }

    /// No, by `cause`.
    pub fn refuted(cause: C) -> Self {
        Self(Said::Refuted(cause))
    }

    /// Nobody can say, by `why`.
    pub fn unknown(why: Why) -> Self {
        Self(Said::Unknown(why))
    }

    /// This answer when it says yes or no, and the one `ask` gives, told why, when it is not known.
    pub fn or_ask<E>(self, ask: impl FnOnce(Why) -> Result<Self, E>) -> Result<Self, E> {
        match self.0 {
            Said::Unknown(why) => ask(why),
            said @ (Said::Proven(_) | Said::Refuted(_)) => Ok(Self(said)),
        }
    }

    /// This answer with the cause of a no named by the question that puts this one.
    pub fn map_cause<D>(self, name: impl FnOnce(C) -> D) -> Answer<P, D> {
        Answer(match self.0 {
            Said::Proven(proof) => Said::Proven(proof),
            Said::Refuted(cause) => Said::Refuted(name(cause)),
            Said::Unknown(why) => Said::Unknown(why),
        })
    }

    /// The proof, or the error `refuse` makes of a no and of an answer nobody knows alike.
    pub fn settle<E>(self, refuse: impl FnOnce(No<C>) -> E) -> Result<Proven<P>, E> {
        match self.0 {
            Said::Proven(proof) => Ok(proof),
            Said::Refuted(cause) => Err(refuse(No::Cause(cause))),
            Said::Unknown(why) => Err(refuse(No::NotKnown(why))),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::answer::{Answer, Evidence, Fact, No, Why};

    type Told = Answer<u8, &'static str>;

    /// A yes settles to its value and its evidence; a no and an answer nobody knows both settle to the error.
    #[test]
    fn only_a_proof_settles_to_a_value() {
        let proof = Told::proven(7, Evidence::Rows).settle(|no| no).unwrap();
        assert_eq!(proof.evidence(), Evidence::Rows);
        assert_eq!(proof.into_value(), 7);
        assert_eq!(Told::refuted("off").settle(|no| no), Err(No::Cause("off")));
        let why = Why::NotListed("a new kind".to_string());
        assert_eq!(
            Told::unknown(why.clone()).settle(|no| no),
            Err(No::NotKnown(why))
        );
    }

    /// Another question names the cause of a no, and leaves a yes and an unknown as they are.
    #[test]
    fn a_cause_is_named_anew_and_nothing_else() {
        let named = |told: Told| told.map_cause(str::len).settle(|no| no);
        assert_eq!(named(Told::refuted("off")), Err(No::Cause(3)));
        assert_eq!(
            named(Told::unknown(Why::NotSaid)),
            Err(No::NotKnown(Why::NotSaid))
        );
        let kept = named(Told::proven(7, Evidence::Fact(Fact::SortsAsItCompares))).unwrap();
        assert_eq!(
            (kept.evidence(), kept.into_value()),
            (Evidence::Fact(Fact::SortsAsItCompares), 7)
        );
    }

    /// Only an answer that is not known puts the second question, and its answer stands, a failure included.
    #[test]
    fn a_second_question_is_put_only_when_the_first_does_not_say() {
        let never = |_| -> Result<Told, String> { panic!("asked again") };
        let read = |told: Result<Told, String>| told.map(|told| told.settle(|no| no));
        let yes = Told::proven(1, Evidence::Catalog);
        let kept = read(yes.or_ask(never)).unwrap().unwrap();
        assert_eq!((kept.evidence(), kept.into_value()), (Evidence::Catalog, 1));
        let no = read(Told::refuted("no").or_ask(never));
        assert_eq!(no, Ok(Err(No::Cause("no"))));

        let told = read(Told::unknown(Why::NotSaid).or_ask(|why| {
            assert_eq!(why, Why::NotSaid);
            Ok(Told::proven(2, Evidence::Rows))
        }));
        let rows = told.unwrap().unwrap();
        assert_eq!((rows.evidence(), rows.into_value()), (Evidence::Rows, 2));
        let lost = read(Told::unknown(Why::NotSaid).or_ask(|_| Err("gone".to_string())));
        assert_eq!(lost, Err("gone".to_string()));
    }
}
