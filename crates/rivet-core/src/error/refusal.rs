//! An engine's own refusal as the cause of a no.

use crate::answer::Answer;
use crate::error::{Code, Result, named_code};

/// The cause of a no that the caller only hands on: the engine's own refusal, with its code and its text.
#[derive(Debug)]
pub struct Refusal(anyhow::Error);

impl Refusal {
    /// The refusal as the error a run stops by.
    pub fn into_error(self) -> anyhow::Error {
        self.0
    }
}

impl<P> Answer<P, Refusal> {
    /// What a check that stops by its own error says: an error that names one of `codes` is the no, every other one a failure to ask.
    pub fn of_check(said: Result<Self>, codes: &[Code]) -> Result<Self> {
        said.or_else(|err| match named_code(&err) {
            Some(code) if codes.contains(&code) => Ok(Self::refuted(Refusal(err))),
            _ => Err(err),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::answer::{Answer, Evidence, No};
    use crate::error::{Refusal, assert_coded, coded, codes};

    /// Only an error with a listed code is the no, handed on as it was; an error of another code or of none stays a failure.
    #[test]
    fn only_a_listed_code_is_a_refusal() {
        let listed = [codes::SOURCE_CDC_TRUNCATED];
        let asked = |err| Answer::<(), Refusal>::of_check(Err(err), &listed);
        let no = asked(coded(codes::SOURCE_CDC_TRUNCATED, "the table is gone"));
        match no.unwrap().settle(|no| no) {
            Err(No::Cause(refusal)) => {
                let err = refusal.into_error();
                assert_coded(&err, "RIVET_SOURCE_CDC_TRUNCATED", 5);
                assert_eq!(err.to_string(), "the table is gone");
            }
            other => panic!("not the refusal: {other:?}"),
        }
        let lost = asked(coded(codes::SOURCE_QUERY_FAILED, "no answer")).err();
        assert_eq!(lost.unwrap().to_string(), "no answer");
        let uncoded = asked(crate::test_anyhow!("no code")).err();
        assert_eq!(uncoded.unwrap().to_string(), "no code");
        let yes = Answer::<(), Refusal>::proven((), Evidence::Log);
        let kept = Answer::of_check(Ok(yes), &listed).unwrap().settle(|no| no);
        assert_eq!(kept.unwrap().evidence(), Evidence::Log);
    }
}
