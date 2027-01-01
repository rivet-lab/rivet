//! What an engine answers about a user's object: proven with its evidence, refuted by a named cause, or not known (ADR-0047).

use crate::enum_with_all;

/// The answer to one question about an object; `P` is what a yes hands on and `C` the causes of a no, an enum of the question's own.
#[must_use = "an answer that is not known is no permission: match all three arms"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer<P, C> {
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
    /// Rivet puts these other questions to the same object, and one of them refuses it.
    Asked(&'static [Question]),
    /// It holds for every object of the engine.
    Fact(Fact),
}

enum_with_all! {
/// A question an [`Evidence::Asked`] may point at, named as the method that puts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Question {
    RefuseALostCdcPosition,
    RefuseARemovedCdcTable,
}
}

enum_with_all! {
/// Something true of every object of an engine, so that no server is asked; each has a live test that shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fact {
    /// The catalog keeps an unquoted name in upper case, so a written name spells its relation.
    UnquotedNamesFoldToUpperCase,
}
}

/// Why an engine cannot say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Why {
    /// The server was asked and does not say.
    NotSaid,
    /// The question itself failed, with the server's text.
    Failed(String),
    /// The engine's table of cases has no row for this one, named here.
    NotListed(String),
}

impl<P> Proven<P> {
    /// `value`, proven by `by`.
    pub fn new(value: P, by: Evidence) -> Self {
        Self { value, by }
    }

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
    /// `value`, proven by `by`.
    pub fn proven(value: P, by: Evidence) -> Self {
        Self::Proven(Proven::new(value, by))
    }

    /// This answer when it says yes or no, and the one `ask` gives, told why, when it is not known.
    pub fn or_ask<E>(self, ask: impl FnOnce(Why) -> Result<Self, E>) -> Result<Self, E> {
        match self {
            Self::Unknown(why) => ask(why),
            known @ (Self::Proven(_) | Self::Refuted(_)) => Ok(known),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::answer::{Answer, Evidence, Proven, Why};

    type Told = Answer<u8, &'static str>;

    /// A proof hands back the value and the evidence it was made with.
    #[test]
    fn a_proof_keeps_its_value_and_its_evidence() {
        let proof = Proven::new(7, Evidence::Rows);
        assert_eq!(proof.evidence(), Evidence::Rows);
        assert_eq!(proof.into_value(), 7);
    }

    /// Only an answer that is not known puts the second question, and its answer stands, a failure included.
    #[test]
    fn a_second_question_is_put_only_when_the_first_does_not_say() {
        let never = |_| -> Result<Told, String> { panic!("asked again") };
        let yes = Told::proven(1, Evidence::Catalog);
        assert_eq!(yes.clone().or_ask(never), Ok(yes));
        assert_eq!(Told::Refuted("no").or_ask(never), Ok(Told::Refuted("no")));

        let rows = Told::proven(2, Evidence::Rows);
        let told = Told::Unknown(Why::NotSaid).or_ask(|why| {
            assert_eq!(why, Why::NotSaid);
            Ok::<_, String>(rows.clone())
        });
        assert_eq!(told, Ok(rows));
        let lost = Told::Unknown(Why::NotSaid).or_ask(|_| Err("gone"));
        assert_eq!(lost, Err("gone"));
    }
}
