#!/usr/bin/env bash
# Partition the mutants of diff-list.txt (listed from pr.diff) into p1.txt, which the offline suite executes, and p2.txt,
# which it never does; publish `reach`, `p1` and `p2`. $MUTANTS_SCOPE holds the cargo-mutants package arguments.
set -euo pipefail
read -ra SCOPE <<< "$MUTANTS_SCOPE"
[ "${#SCOPE[@]}" -gt 0 ] || SCOPE=(--workspace)
say() { echo "$1=$2" >> "$GITHUB_OUTPUT"; }
COUNT=$(grep -c . diff-list.txt || true)
rm -f fn-extents.tsv

# WHAT CAN THE OFFLINE SUITE EVEN REACH? Measured once, so the run below
# can spend its budget on mutants it is able to kill.
#
# The gate used to grade one undifferentiated pile and went quiet exactly
# where the risk is highest: past the budget it graded NOTHING, and inside
# it every MISSED mutant read alike. Measured on the 2026-08-21 refactor
# branch: 42 mutants, 30 minutes, 16 missed — of which ONE was a real gap
# (a pure function whose whole-body stub would have let a FAILED run exit
# 0) and 15 were live-only bodies `cargo mutants -- --lib --bins` cannot
# kill at all. Fifteen unkillable misses is how the one real finding gets
# ignored, and it is the same "--lib on a live-only path" scope-honesty
# reading CLAUDE.md already insists on: read a survivor as "no UNIT test
# executes this", not as N gaps.
#
# `--lib --bins` here is not a detail: it must be the SAME test scope the
# mutation run uses (`cargo mutants … -- --lib --bins`), or the coverage
# would describe a different suite from the one doing the killing.
#
# A failure here never fails the script, deliberately: this measurement is a
# REFINEMENT, never a precondition. If cargo-llvm-cov fails to install,
# the build breaks, or the run outlasts its 25 minutes, `fn-extents.tsv`
# is absent, the classifier is told nothing, and every in-diff mutant is
# graded strictly — this gate's behaviour before prioritisation existed.
# The one thing that must never happen is an unreadable report arriving as
# "no function is covered", which would move a whole diff into the
# report-only class; `mutants_classify.py reach` fails loudly on any shape
# it does not recognise rather than emit an empty answer.
rustup component add llvm-tools-preview \
  && timeout 25m cargo llvm-cov --workspace --lib --bins --json --output-path cov.json \
  && python3 .github/scripts/mutants_classify.py reach cov.json fn-extents.tsv \
  || rm -f fn-extents.tsv

# PRIORITISE, then budget — they are not the same decision, and doing
# only the second is what made this gate useless on the diffs that
# need it most. Every in-diff mutant is put in one of two classes on
# MEASURED evidence (see the measurement above):
#
#   P1  its line is inside a function llvm-cov saw EXECUTE under
#       `--lib --bins`. A test ran this code and did not notice the
#       mutation: an assertion gap in this diff. Graded first, and its
#       verdict is what this job reports.
#   P2  its line is inside a function measured at ZERO executions. No
#       offline assertion can kill it, so failing on it teaches people
#       to pad diffs or stop touching live-only files. Reported, in
#       the vocabulary .cargo/mutants.toml already triages in.
#
# Everything the classifier does not KNOW — no measurement, a file the
# report never mentions, a line no extent covers, an unparseable name
# — is P1. The split may only ever excuse a function OBSERVED at zero,
# and the granularity is the FUNCTION: a never-taken branch inside an
# executed function stays P1, because a test can reach it and "you
# added a path and tested none of it" is this gate's core finding.
CLASSIFY=.github/scripts/mutants_classify.py
if [ -s fn-extents.tsv ]; then
  REACH=measured
  python3 "$CLASSIFY" partition diff-list.txt --extents fn-extents.tsv \
    --p1 p1.txt --p2 p2.txt --drop-p1 drop-p1.txt --drop-p2 drop-p2.txt --src src,crates
else
  REACH=unmeasured
  python3 "$CLASSIFY" partition diff-list.txt \
    --p1 p1.txt --p2 p2.txt --drop-p1 drop-p1.txt --drop-p2 drop-p2.txt
  echo "::warning::the offline-reach measurement produced nothing (see the log above), so no mutant was deprioritised: the whole diff is graded and any miss is red — this gate's behaviour before prioritisation. Fail-closed, but the budget is being spent on mutants that may be unkillable offline."
fi
P2=$(grep -c . p2.txt || true)
DROP_P2=()
if [ "$REACH" = "measured" ] && [ "$P2" -gt 0 ]; then
  while IFS= read -r pat; do DROP_P2+=(--exclude-re "$pat"); done < drop-p2.txt
  # The restriction is VERIFIED, not claimed. These regexes are
  # GENERATED, and an over-broad exclusion silently un-grading P1
  # mutants is precisely the defect `mutants_exclusions.py` polices in
  # the hand-written list (`in check` also ate `check_null_ratios` &
  # co). So the corpus is re-listed with them applied and the
  # remainder must be EXACTLY P1 — if it is not, they are discarded
  # and the whole diff is graded. A wrong restriction must not be the
  # thing that decides what gets graded.
  cargo mutants "${SCOPE[@]}" --in-diff pr.diff "${DROP_P2[@]}" --list --colors=never > p1-check.txt
  if ! python3 "$CLASSIFY" verify p1.txt p1-check.txt; then
    REACH=unverified
    DROP_P2=()
    P2=0
    echo "::warning::the generated P2 exclusions did not remove exactly the report-only class (errors above), so they are DISCARDED and every in-diff mutant is graded."
  fi
fi
if [ "$REACH" != "measured" ]; then
  # Nothing is deprioritised: the graded class is the whole diff.
  P2=0
  cp diff-list.txt p1.txt
  : > p2.txt
fi
P1=$((COUNT - P2))
say reach "$REACH"
say p1 "$P1"
say p2 "$P2"
