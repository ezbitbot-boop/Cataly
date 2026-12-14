//! Rule-based reading of the follow-ups promised in an answer.

use std::sync::LazyLock;

use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use regex::{Captures, Regex};

use crate::jobs::event::one_line;
use crate::log;

/// The furthest ahead a time is taken as a promise.
const AHEAD_MAX_MS: i64 = 36 * 3_600_000;
/// The shortest and longest repeat taken.
pub(super) const EVERY_MIN_MS: i64 = 5 * 60_000;
pub(super) const EVERY_MAX_MS: i64 = 12 * 3_600_000;
/// The most times one answer is watched for.
const BY_MAX: usize = 4;
/// How much of the promising sentence is kept, in characters.
pub(super) const SAID_MAX: usize = 200;
/// How much of a condition's words the model is shown, in characters.
const CONDITION_MAX: usize = 80;

/// What a sentence promises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A follow-up by this instant (a time of day, or a delay from the answer), epoch ms.
    By(i64),
    /// A follow-up every this many milliseconds.
    Every(i64),
    /// A follow-up when the work it is about ends.
    When,
}

/// One promise read from an answer, with the sentence that made it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Promise {
    pub(crate) kind: Kind,
    pub(crate) said: String,
}

/// The fixed patterns, compiled once.
struct Patterns {
    /// Korean first-person commitments other than the `ㄹ게` and `겠` endings ([`commits`]), on a
    /// verb of doing: `할 예정`, `올릴 거예요`, `볼 테니` (never `걸릴 거야`, `나올 예정`).
    ko_commit: Regex,
    en_commit: Regex,
    en_past: Regex,
    en_past_clock: Regex,
    en_perfect_condition: Regex,
    ko_past_clock: Regex,
    estimate: Regex,
    /// `22:25`, `9:05 pm`.
    clock: Regex,
    /// `10시`, `10시 반`, `10시 30분`; `시간` (hours) is no time of day.
    ko_hour: Regex,
    /// `at 10`, `by 10pm`, `around 9 am`; a bare hour needs its preposition.
    en_hour: Regex,
    /// `30분 후`, `한 시간 반 뒤`, `1시간 30분 안에`.
    ko_after: Regex,
    /// `in 30 minutes`, `within an hour`, `in about half an hour`, `in 1 hour and 30 minutes`,
    /// `in an hour and a half`.
    en_after: Regex,
    /// `30분마다`, `1시간 간격으로`, `시간마다`, `1시간 30분마다`, `한 시간 반마다`, `매시간`, `매 30분`.
    ko_every: Regex,
    /// `every 30 minutes`, `every hour`, `every 1 hour and 30 minutes`, `every hour and a half`,
    /// `hourly`.
    en_every: Regex,
    /// `끝나면`, `나오는 대로`, `완료되자마자`.
    ko_when: Regex,
    /// `when it finishes`, `once the run is done`, `as soon as CI passes`, `if it ends early`.
    en_when: Regex,
    /// Ends of work the rules leave out, kept as conditions for the model to decide: `끝난 후`,
    /// `빌드 후에`, `정리되는 대로`, `when it wraps up`, `once it succeeds`, `upon completion`.
    cond: Regex,
    ko_stop: Regex,
    en_stop: Regex,
    /// A complement of a checking verb (`check that it finished`), not the timing of the check.
    en_indirect: Regex,
    /// A cadence that belongs to a descriptive clause or a refresh, not to the speaker.
    en_descriptive: Regex,
    ko_compact_report: Regex,
    /// A word that modifies a noun (`갱신되는 파일`, `하던 보고`): a repeat right before it
    /// describes the noun, not the speaker's follow-ups.
    ko_adnominal: Regex,
}

static PATTERNS: LazyLock<Result<Patterns, String>> = LazyLock::new(|| {
    let re = |p: &str| Regex::new(p).map_err(|e| e.to_string());
    Ok(Patterns {
        ko_commit: re(
            r"(할|볼|드릴|올릴|알릴|보낼|남길|줄)\s?(거예요|거에요|거야|겁니다|것입니다|예정|테니)",
        )?,
        en_commit: re(
            r"\b(i'll|i will|i'm going to|i am going to|i shall|we'll|we will|let you know|get back to you|will (check|report|update|post|send|ping|follow up|look|share|confirm|reply|answer|circle back|come back|write))\b",
        )?,
        en_past: re(
            r"\b(was|were|did|had|finished|started|ended|completed|posted|sent|ran|ago|yesterday)\b|\b(?:i|we)(?:'ve|\s+have)?\s+(?:checked|confirmed|verified|reported|replied|answered|looked|told)\b",
        )?,
        en_past_clock: re(
            r"\b(?:(?:that|which|i|we|they|(?P<object>(?:keep|get|have|leave)\s+)?you)\s+(?:(?:have|has|had)\s+)?|(?:was|were)\s+|it\s+(?:has|had)\s+)(?:finished|started|ended|completed|posted|sent|checked|confirmed|verified|reported|replied|answered|looked|told|launched|ran)\s+(?:it\s+)?(?:at|by|around)\s*$",
        )?,
        en_perfect_condition: re(
            r"^\s*(?:once|when|after|as soon as)\s+(?:(?:i|we|they)(?:'ve|\s+have)|it(?:'s|\s+has))\b",
        )?,
        ko_past_clock: re(r"^(?:에\s*)?(?:시작한|끝난|올린|돌린|확인한|완료한|보낸|게시한)\s")?,
        estimate: re(
            r"\beta\b|예상|expected|estimated|projected|(종료|완료|끝날|마칠|도착|될)\s?예정",
        )?,
        clock: re(r"(\d{1,2}):(\d{2})(\s*(am|pm))?")?,
        ko_hour: re(r"(\d{1,2})\s?시(간)?(\s?(\d{1,2})\s?분|\s?(반))?")?,
        en_hour: re(r"(\b(at|by|around|before|until|till)\s+)?\b(\d{1,2})\s*(am|pm)?\b")?,
        ko_after: re(
            r"(?:(\d+(?:\.\d+)?|한|두|세|네|다섯|여섯)\s?시간(\s?반)?)?\s?(?:(\d+)\s?분)?\s?(?:정도|쯤|가량)?\s?(후|뒤|안에|안으로|내로|이내|있다가)",
        )?,
        en_after: re(
            r"\b(in|within)\s+(about\s+|around\s+|roughly\s+|~\s*)?(\d+(?:\.\d+)?|an?|one|two|three|four|five|ten|fifteen|twenty|thirty|forty|half an?|a few)\s*(?:(minutes?|mins?|m)|(hours?|hrs?|h)(?:\s+(?:and\s+)?(\d+|one|two|three|four|five|six|ten|twelve|fifteen|twenty|thirty|forty)\s*(?:minutes?|mins?|m)|\s+and\s+(a half))?)\b",
        )?,
        ko_every: re(
            r"(?:(\d+(?:\.\d+)?|한|두|세|네|다섯|여섯)\s?)?(시간)(\s?반)?(?:\s?(\d+)\s?분)?\s?(?:마다|간격(?:으로)?|에\s?한\s?번)|(?:(\d+(?:\.\d+)?|한|두|세|네|다섯|여섯)\s?)?(분)\s?(?:마다|간격(?:으로)?|에\s?한\s?번)|매\s?(?:(\d+)\s?)?(시간)(\s?반)?(?:\s?(\d+)\s?분)?|매\s?(\d+)?\s?(분)",
        )?,
        en_every: re(
            r"\bevery\s+(\d+(?:\.\d+)?|an?|one|two|three|four|six|twelve|half an?)?\s*(?:(minutes?|mins?)|(hours?|hrs?)(?:\s+(?:and\s+)?(\d+|one|two|three|four|five|six|ten|twelve|fifteen|twenty|thirty|forty)\s*(?:minutes?|mins?)|\s+and\s+(a half))?)\b|\b(half-hourly|hourly)\b",
        )?,
        ko_when: re(
            r"(끝나|끝내|마치|마무리되|완료되|완료하|종료되|종료하|보고하|(?:보고|결과|답)(?:이|가|을|를)?\s+(?:오|받으)|다\s+되|나오|올라오|들어오|도착하|통과하|제출되|머지되|배포되|푸시되|준비되|돌아오|뜨)(면|는\s?대로|자마자)",
        )?,
        en_when: re(
            r"\b(when|once|as soon as|after|if)\b[^,;]{0,60}?\b(finish(es|ed)?|done|complete[sd]?|lands?|ready|pass(es)?|merged?|ends?|reports|hears? back|comes? (back|in|out)|results?|is up|goes through)\b",
        )?,
        cond: re(
            r"(끝난|끝내고|끝나고|마친|마치고|완료된|완료하고|종료된|마무리된|마무리하고)\s?(후|뒤|다음|나서)|(완료|종료|작업|빌드|배포|실행|학습|테스트|머지|검증|리뷰)\s?(후|뒤)에?(?:\s|$|[.,!?])|되는\s?대로|되자마자|\b(when(ever)?|once|as soon as|after|if|upon|on)\b[^,;]{0,60}?\b(wraps? up|is over|succeed(s|ed)?|fail(s|ed)?|returns?|responds?|repl(y|ies)|gets? back|turns? (green|red)|settles?|completion)\b",
        )?,
        ko_stop: re(
            r"(?:이번이|이게|여기까지가)\s*마지막\s*(?:보고|업데이트)(?:입니다|예요|이에요|야)?[.!。]*$|마지막\s*(?:보고|업데이트)(?:입니다|예요|이에요|야|를\s*(?:드립|올립|남깁))|(?:보고|업데이트)(?:는|를)?\s*(?:이제|여기서)?\s*(?:그만|중단)\s*(?:할게|하겠|합니다|할께)|더\s*(?:이상|는)\s*(?:보고|업데이트)(?:하지|는|를\s*하지)\s*않",
        )?,
        en_stop: re(
            r"^(?:(?:this|here) is (?:the|my) (?:final|last) update|(?:(?:i'll|i will|we'll|we will) (?:stop|be stopping)|(?:i'm|i am|we're|we are) stopping|stopping|no more) (?:the |my )?(?:(?:hourly|regular|periodic) )?updates)(?: here| now| for now| from me| going forward)*[.!]*$",
        )?,
        en_indirect: re(
            r"\b(?:check|confirm|verify|see|find out|make sure)\b[^,;]{0,80}?\b(whether|if|that)\b|\b(whether)\b",
        )?,
        en_descriptive: re(
            r"\b(?:that|which)\s+(?:(?:is|are|gets?|will)\s+)?(?:refresh(?:es|ed|ing)?|updat(?:e[sd]?|ing)|poll(?:s|ed|ing)?|runs?)\b|\b(?:refresh(?:es|ed|ing)?|poll(?:s|ed|ing)?|auto-updat(?:e[sd]?|ing))\s+$",
        )?,
        ko_compact_report: re(r"^한\s*줄(?:씩)?[.!。]*$")?,
        ko_adnominal: re(r"^(?:(?:자동(?:으로)?|주기적으로|계속|정기적으로)\s+)?\S*(는|던)(\s|$)")?,
    })
});

/// The patterns; `None` (logged) if one did not compile, which the tests rule out.
fn patterns() -> Option<&'static Patterns> {
    match &*PATTERNS {
        Ok(p) => Some(p),
        Err(e) => {
            log::warn("promise patterns not compiled", &[("error", e)]);
            None
        }
    }
}

/// The promises in `text`, an answer posted at `now` (epoch ms) on a machine in `zone`: every time
/// it names (at most [`BY_MAX`]), the shortest repeat and one end of work. A clause that ends
/// the updates promises nothing.
pub(crate) fn read(text: &str, now: i64, zone: &TimeZone) -> Vec<Promise> {
    let Some(pat) = patterns() else {
        return Vec::new();
    };
    let mut found: Vec<Promise> = Vec::new();
    for sentence in sentences(&normal(text)) {
        let committed = commits(pat, &sentence);
        let mut promise = |kind| {
            found.push(Promise {
                kind,
                said: one_line(sentence.trim(), SAID_MAX),
            });
        };
        let clauses = clauses(pat, &sentence);
        for (i, &clause) in clauses.iter().enumerate() {
            if negated(clause) || ends_repeat(pat, clause) {
                continue;
            }
            if committed && timed(pat, clause) {
                for at in due(pat, clause, now, zone, true) {
                    promise(Kind::By(at));
                }
            }
            for cue in repeat_cues(pat, clause) {
                if !cue.described && repeat_commit(pat, &clauses, i, &cue) {
                    promise(Kind::Every(cue.period));
                }
            }
            if committed && when_cue(pat, clause) {
                promise(Kind::When);
            }
        }
    }
    capped(found)
}

/// What one answer is watched for, of `found` in the order said: the first [`BY_MAX`] distinct
/// times (earliest first), the shortest repeat and the first end of work.
pub(super) fn capped(found: impl IntoIterator<Item = Promise>) -> Vec<Promise> {
    let mut by: Vec<Promise> = Vec::new();
    let mut every: Option<Promise> = None;
    let mut when: Option<Promise> = None;
    for p in found {
        match p.kind {
            Kind::By(at) => {
                if by.len() < BY_MAX && !by.iter().any(|b| b.kind == Kind::By(at)) {
                    by.push(p);
                }
            }
            Kind::Every(period) => {
                if every
                    .as_ref()
                    .is_none_or(|e| matches!(e.kind, Kind::Every(t) if period < t))
                {
                    every = Some(p);
                }
            }
            Kind::When => {
                if when.is_none() {
                    when = Some(p);
                }
            }
        }
    }
    by.sort_by_key(|p| match p.kind {
        Kind::By(at) => at,
        _ => 0,
    });
    by.into_iter().chain(every).chain(when).collect()
}

/// Whether `text` ends the promised repeats in its room.
pub(crate) fn stops(text: &str) -> bool {
    patterns().is_some_and(|pat| {
        sentences(&normal(text))
            .iter()
            .any(|s| clauses(pat, s).into_iter().any(|c| ends_repeat(pat, c)))
    })
}

fn ends_repeat(pat: &Patterns, clause: &str) -> bool {
    let clause = clause.trim().trim_end_matches([',', ';', '，']).trim_end();
    let clause = [" and", " but", " then"]
        .iter()
        .find_map(|end| clause.strip_suffix(end))
        .unwrap_or(clause);
    !clause.ends_with('?') && (pat.ko_stop.is_match(clause) || pat.en_stop.is_match(clause))
}

/// Whether `clause` says what the speaker will not do (`기다리지 않을게`, `I won't`).
fn negated(clause: &str) -> bool {
    [
        "지 않을",
        "지 않겠",
        "지 않고",
        "안 할",
        "안 볼",
        "won't",
        "will not",
        "not going to",
        "i'll not",
    ]
    .iter()
    .any(|w| clause.contains(w))
}

/// Lower case, straight apostrophes, `a.m.`/`p.m.` as `am`/`pm`, no emphasis marks.
fn normal(text: &str) -> String {
    text.to_lowercase()
        .replace(['’', '‘'], "'")
        .replace("a.m.", "am")
        .replace("p.m.", "pm")
        .replace(['*', '_', '`'], "")
}

/// Sentences: lines, cut after `.`, `!`, `?` or `。` that ends a word.
fn sentences(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\n' {
            out.push(std::mem::take(&mut current));
            continue;
        }
        current.push(c);
        if matches!(c, '.' | '!' | '?' | '。') && chars.peek().is_none_or(|n| n.is_whitespace()) {
            out.push(std::mem::take(&mut current));
        }
    }
    out.push(current);
    out.retain(|s| !s.trim().is_empty());
    out
}

/// Clauses of a sentence: cut after punctuation and common coordinating or causal endings, never
/// inside one span of time (`in 1 hour and 30 minutes`, `every hour and a half`).
fn clauses<'s>(pat: &Patterns, sentence: &'s str) -> Vec<&'s str> {
    let spans: Vec<std::ops::Range<usize>> = pat
        .en_after
        .find_iter(sentence)
        .chain(pat.en_every.find_iter(sentence))
        .map(|m| m.range())
        .collect();
    let mut cuts = vec![0];
    for (at, c) in sentence.char_indices() {
        if matches!(c, ',' | ';' | '，') {
            cuts.push(at + c.len_utf8());
        }
    }
    for joint in [
        " and ",
        " but ",
        " then ",
        " so ",
        "고 ",
        "는데 ",
        "지만 ",
        "며 ",
        "으니 ",
        "으니까 ",
        "으므로 ",
        "어서 ",
        "아서 ",
    ] {
        for (at, _) in sentence.match_indices(joint) {
            // The noun in `보고 오면` is not a clause ending.
            if joint == "고 "
                && sentence
                    .get(..at)
                    .and_then(|head| head.split_whitespace().next_back())
                    == Some("보")
            {
                continue;
            }
            cuts.push(at + joint.len());
        }
    }
    cuts.retain(|cut| !spans.iter().any(|r| r.start < *cut && *cut < r.end));
    cuts.sort_unstable();
    cuts.dedup();
    cuts.push(sentence.len());
    cuts.iter()
        .zip(cuts.iter().skip(1))
        .filter_map(|(from, to)| sentence.get(*from..*to))
        .filter(|c| !c.trim().is_empty())
        .collect()
}

/// The final consonant of a Hangul syllable (0 none, 8 ㄹ, 20 ㅆ), `None` for anything else.
fn final_of(c: char) -> Option<u32> {
    let code = u32::from(c);
    (0xAC00..=0xD7A3)
        .contains(&code)
        .then(|| (code - 0xAC00) % 28)
}

/// Whether `sentence` commits its speaker: a Korean `ㄹ게`/`ㄹ께` ending (`할게`, `드릴게`), `겠` after
/// a verb of doing (`하겠`, `드리겠`, `보겠`), the other Korean forms of `ko_commit`, or an English
/// first-person future.
fn commits(pat: &Patterns, sentence: &str) -> bool {
    if pat.ko_commit.is_match(sentence) || pat.en_commit.is_match(sentence) {
        return true;
    }
    let chars: Vec<char> = sentence.chars().collect();
    chars
        .iter()
        .zip(chars.iter().skip(1))
        .enumerate()
        .any(|(i, (&before, &at))| {
            let after = chars.get(i + 2).copied();
            let rieul = final_of(before) == Some(8) && !matches!(before, '알' | '될' | '길' | '멀');
            let ending = after.is_none_or(|a| a == '요' || final_of(a).is_none());
            ((at == '게' || at == '께') && rieul && ending)
                || (at == '겠' && matches!(before, '하' | '리' | '보' | '주' | '오' | '가'))
        })
}

/// Where an English indirect question or the complement of a checking verb starts.
fn indirect(pat: &Patterns, clause: &str) -> Option<usize> {
    let matched = pat.en_indirect.captures(clause)?;
    matched.get(1).or_else(|| matched.get(2)).map(|m| m.start())
}

/// A time or delay may describe a future action, not a past action or estimate. The object of
/// checking (e.g. `끝났나 확인할게` or `check that it finished`) does not make the check past.
fn timed(pat: &Patterns, clause: &str) -> bool {
    let mut chars = clause.chars().peekable();
    while let Some(c) = chars.next() {
        if final_of(c) == Some(20) && !matches!(c, '있' | '겠') {
            match chars.peek().copied() {
                Some('나') => {}
                Some('는') if chars.clone().nth(1) == Some('지') => {}
                _ => return false,
            }
        }
    }
    let head = indirect(pat, clause)
        .and_then(|at| clause.get(..at))
        .unwrap_or(clause);
    let before_commitment = pat
        .en_commit
        .find(head)
        .and_then(|m| head.get(..m.start()))
        .unwrap_or(head);
    (!pat.en_past.is_match(before_commitment) || pat.en_perfect_condition.is_match(head))
        && !pat.estimate.is_match(clause)
}

fn when_cue(pat: &Patterns, clause: &str) -> bool {
    let object = indirect(pat, clause);
    ko_when(pat, clause).any(|m| {
        let rest = clause.get(m.end()..).unwrap_or_default().trim_start();
        !rest.starts_with("안 되") && !rest.starts_with("안 돼")
    }) || pat
        .en_when
        .find_iter(clause)
        .any(|m| Some(m.start()) != object)
}

/// Where `clause` says when something ends in Korean (`끝나면`, not `끝나면서`).
fn ko_when<'t>(pat: &'t Patterns, clause: &'t str) -> impl Iterator<Item = regex::Match<'t>> + 't {
    pat.ko_when
        .find_iter(clause)
        .filter(|m| !clause.get(m.end()..).unwrap_or("").starts_with('서'))
}

/// A number in words or digits; `None` when it is neither.
fn amount(word: &str) -> Option<f64> {
    Some(match word.trim() {
        "" | "a" | "an" | "one" | "한" => 1.0,
        "two" | "두" => 2.0,
        "three" | "세" => 3.0,
        "four" | "네" => 4.0,
        "five" | "다섯" | "a few" => 5.0,
        "six" | "여섯" => 6.0,
        "ten" => 10.0,
        "twelve" => 12.0,
        "fifteen" => 15.0,
        "twenty" => 20.0,
        "thirty" => 30.0,
        "forty" => 40.0,
        "half a" | "half an" => 0.5,
        digits => digits.parse().ok()?,
    })
}

/// Milliseconds in `amount` of `unit` (minutes or hours, in either language).
#[allow(clippy::cast_possible_truncation)]
fn span(amount: f64, unit: &str) -> i64 {
    let minutes = if unit.starts_with('h') || unit == "시간" {
        amount * 60.0
    } else {
        amount
    };
    (minutes * 60_000.0).round() as i64
}

/// Milliseconds in one span told in parts, in either language: `hours` hours, half an hour more
/// with `half` (`한 시간 반`, `an hour and a half`) and `minutes` in words or digits (`""` for none),
/// as in `1시간 30분` or `1 hour and 30 minutes`. `None` when it overflows.
fn hours_and_minutes(hours: f64, half: bool, minutes: &str) -> Option<i64> {
    let half = if half { span(0.5, "hours") } else { 0 };
    let minutes = if minutes.is_empty() {
        0
    } else {
        span(amount(minutes)?, "minutes")
    };
    span(hours, "hours").checked_add(half)?.checked_add(minutes)
}

/// The text of group `i`, or "".
fn group<'t>(c: &Captures<'t>, i: usize) -> &'t str {
    c.get(i).map_or("", |m| m.as_str())
}

/// A clock reading before it is placed on the calendar.
struct Clock {
    hour: u32,
    minute: u32,
    meridiem: Meridiem,
    two_digits: bool,
}

/// The surrounding words can date a past action instead of the promised follow-up.
fn historical_clock(pat: &Patterns, before: &str, after: &str) -> bool {
    let after = after.trim_start();
    (pat.en_past_clock
        .captures(before)
        .is_some_and(|m| m.name("object").is_none())
        && !pat.en_perfect_condition.is_match(before))
        || pat.ko_past_clock.find(after).is_some_and(|past| {
            let rest = after.get(past.end()..).unwrap_or_default().trim_start();
            !["후", "뒤", "다음", "나서"].iter().any(|word| {
                rest.strip_prefix(word)
                    .is_some_and(|suffix| !suffix.starts_with('로'))
            })
        })
}

fn clocks(pat: &Patterns, clause: &str, rule: bool) -> Vec<Clock> {
    let mut found = Vec::new();
    let before = |at: usize| clause.get(..at).unwrap_or_default();
    let after = |at: usize| clause.get(at..).unwrap_or_default();
    let start_of = |range: &std::ops::Range<usize>| {
        clause
            .get(range.end..)
            .is_some_and(|rest| rest.trim_start().starts_with("부터"))
            || ["since ", "from "]
                .iter()
                .any(|w| before(range.start).ends_with(w))
    };
    let historical = |range: &std::ops::Range<usize>| {
        rule && historical_clock(pat, before(range.start), after(range.end))
    };
    let mut covered: Vec<std::ops::Range<usize>> = Vec::new();
    for c in pat.clock.captures_iter(clause) {
        let (Some(whole), Some(hour)) = (c.get(0), c.get(1)) else {
            continue;
        };
        if bounded(clause, &whole.range())
            && !start_of(&whole.range())
            && !historical(&whole.range())
        {
            found.push(Clock {
                hour: num(hour.as_str()),
                minute: num(group(&c, 2)),
                meridiem: Meridiem::of(
                    c.get(4).map(|m| m.as_str()),
                    before(whole.start()),
                    after(whole.end()),
                ),
                // `09:00` is a 24-hour time; `9:00` may be either half of the day.
                two_digits: hour.as_str().len() == 2,
            });
        }
        covered.push(whole.range());
    }
    for c in pat.ko_hour.captures_iter(clause) {
        let Some(hour) = c.get(1) else {
            continue;
        };
        let whole = c.get(0).map_or(hour.range(), |m| m.range());
        if c.get(2).is_some()
            || !bounded(clause, &hour.range())
            || start_of(&whole)
            || historical(&whole)
        {
            continue;
        }
        let minute = if c.get(5).is_some() {
            30
        } else {
            num(group(&c, 4))
        };
        found.push(Clock {
            hour: num(hour.as_str()),
            minute,
            meridiem: Meridiem::of(None, before(hour.start()), ""),
            two_digits: false,
        });
    }
    for c in pat.en_hour.captures_iter(clause) {
        let (Some(whole), Some(hour)) = (c.get(0), c.get(3)) else {
            continue;
        };
        if covered.iter().any(|r| r.contains(&hour.start())) || !bounded(clause, &hour.range()) {
            continue;
        }
        let rest = clause.get(whole.end()..).unwrap_or("").trim_start();
        let named = c.get(4).is_some()
            || (c.get(1).is_some()
                && (rest.is_empty()
                    || rest.starts_with(['.', '!', '?'])
                    || [
                        "o'clock", "today", "tonight", "tomorrow", "and ", "then", "kst", "utc",
                    ]
                    .iter()
                    .any(|w| rest.starts_with(w))));
        if named && !start_of(&whole.range()) && !historical(&hour.range()) {
            found.push(Clock {
                hour: num(hour.as_str()),
                minute: 0,
                meridiem: Meridiem::of(
                    c.get(4).map(|m| m.as_str()),
                    before(whole.start()),
                    after(whole.end()),
                ),
                two_digits: false,
            });
        }
    }
    found.retain(|c| c.hour <= 23 && c.minute <= 59);
    found
}

/// The instants `clause` promises, earliest first: the times of day it names, and the end of each
/// delay it names from `now`. A time something runs from (`17:26부터`, `since 9:00`) is none.
fn due(pat: &Patterns, clause: &str, now: i64, zone: &TimeZone, rule: bool) -> Vec<i64> {
    let tomorrow = clause.contains("내일") || clause.contains("tomorrow");
    let mut found: Vec<i64> = clocks(pat, clause, rule)
        .into_iter()
        .filter_map(|c| {
            at_time(
                c.hour,
                c.minute,
                c.meridiem,
                c.two_digits,
                tomorrow,
                now,
                zone,
            )
        })
        .chain(delays(pat, clause).filter_map(|delay| now.checked_add(delay)))
        .filter(|t| {
            t.checked_sub(now)
                .is_some_and(|d| (1..=AHEAD_MAX_MS).contains(&d))
        })
        .collect();
    found.sort_unstable();
    found.dedup();
    found
}

/// Bounded delays in milliseconds. Reject an out-of-range amount before adding it to the answer time.
fn delays<'a>(pat: &'a Patterns, clause: &'a str) -> impl Iterator<Item = i64> + 'a {
    let ko = pat.ko_after.captures_iter(clause).filter_map(|c| {
        if c.get(1).is_none() && c.get(3).is_none() {
            return None;
        }
        let hours = if c.get(1).is_some() {
            amount(group(&c, 1))?
        } else {
            0.0
        };
        hours_and_minutes(hours, c.get(2).is_some(), group(&c, 3))
    });
    let en = pat.en_after.captures_iter(clause).filter_map(|c| {
        let n = amount(group(&c, 3))?;
        if c.get(5).is_some() {
            hours_and_minutes(n, c.get(7).is_some(), group(&c, 6))
        } else {
            Some(span(n, "minutes"))
        }
    });
    ko.chain(en).filter(|d| (1..=AHEAD_MAX_MS).contains(d))
}

/// Whether the number at `range` of `text` stands alone: no letter, digit, `:`, `.` or `+` right
/// before it (`v1`, `12:30:45`, `+09:00`), and no digit right after it.
fn bounded(text: &str, range: &std::ops::Range<usize>) -> bool {
    let before = text.get(..range.start).and_then(|t| t.chars().next_back());
    let after = text.get(range.end..).and_then(|t| t.chars().next());
    before.is_none_or(|c| !c.is_ascii_alphanumeric() && !matches!(c, ':' | '.' | '+'))
        && after.is_none_or(|c| !c.is_ascii_digit())
}

fn num(text: &str) -> u32 {
    text.parse().unwrap_or(0)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Meridiem {
    Am,
    Pm,
    /// `밤`, `tonight`: evening hours, and after midnight up to 4 (`밤 1시`, `밤 12시 반`).
    Night,
    Either,
}

impl Meridiem {
    /// An explicit suffix wins, then a nearby day-part (`오후 3시`, `tonight at 10`, `at 10 tonight`).
    fn of(english: Option<&str>, before: &str, after: &str) -> Self {
        match english.map(str::trim) {
            Some("am") => return Self::Am,
            Some("pm") => return Self::Pm,
            _ => {}
        }
        if after
            .trim_start()
            .split(|c: char| !c.is_ascii_alphabetic())
            .next()
            == Some("tonight")
        {
            return Self::Night;
        }
        let skip = before.chars().count().saturating_sub(12);
        let tail: String = before.chars().skip(skip).collect();
        if ["밤", "tonight"].iter().any(|w| tail.contains(w)) {
            Self::Night
        } else if ["오후", "저녁", "evening"].iter().any(|w| tail.contains(w)) {
            Self::Pm
        } else if ["오전", "아침", "새벽", "morning"]
            .iter()
            .any(|w| tail.contains(w))
        {
            Self::Am
        } else {
            Self::Either
        }
    }
}

/// The first instant after `now` at `h:m` in `zone` (tomorrow's with `tomorrow`). An hour without
/// a half of the day, not written as a 24-hour `HH`, may be either half.
fn at_time(
    h: u32,
    m: u32,
    meridiem: Meridiem,
    two_digits: bool,
    tomorrow: bool,
    now: i64,
    zone: &TimeZone,
) -> Option<i64> {
    let hours: Vec<u32> = match meridiem {
        Meridiem::Pm if h < 12 => vec![h + 12],
        Meridiem::Night | Meridiem::Am if h == 12 => vec![0],
        Meridiem::Night if (5..12).contains(&h) => vec![h + 12],
        Meridiem::Either if h <= 12 && !two_digits => vec![h % 12, h % 12 + 12],
        _ => vec![h],
    };
    let today: Date = Timestamp::from_millisecond(now)
        .ok()?
        .to_zoned(zone.clone())
        .date();
    let days: Vec<Date> = if tomorrow {
        vec![today.tomorrow().ok()?]
    } else {
        vec![today, today.tomorrow().ok()?]
    };
    days.iter()
        .flat_map(|d| hours.iter().map(move |h| (*d, *h)))
        .filter_map(|(d, h)| {
            let h = i8::try_from(h).ok()?;
            let m = i8::try_from(m).ok()?;
            d.at(h, m, 0, 0)
                .to_zoned(zone.clone())
                .ok()
                .map(|z| z.timestamp().as_millisecond())
        })
        .filter(|t| *t > now)
        .min()
}

struct RepeatCue {
    period: i64,
    linked: bool,
    compact: bool,
    /// The cadence describes a noun or a background refresh (`갱신되는 파일`, `a page that
    /// refreshes every`), which the rules never take as the speaker's.
    described: bool,
}

/// Cadences in `clause` within the repeat bounds. A cadence can borrow the next clause's commitment
/// only if it stands on its own ("Every 30 minutes,") or leads a connected Korean clause
/// ("30분마다 확인하고 알려드릴게요").
fn repeat_cues<'a>(pat: &'a Patterns, clause: &'a str) -> impl Iterator<Item = RepeatCue> + 'a {
    let standalone = |rest: &str| {
        rest.trim_matches(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | '，'))
            .is_empty()
    };
    let ko = pat.ko_every.captures_iter(clause).filter_map(move |c| {
        let whole = c.get(0)?;
        let rest = clause.get(whole.end()..)?.trim_start();
        let starts = clause.get(..whole.start())?.trim().is_empty();
        // `N시간 반 M분마다` and `매 N시간 반 M분`, else `N분마다` and `매 N분`.
        let period = if c.get(2).or(c.get(8)).is_some() {
            let hours = c.get(1).or(c.get(7)).map_or("", |m| m.as_str());
            let minutes = c.get(4).or(c.get(10)).map_or("", |m| m.as_str());
            hours_and_minutes(amount(hours)?, c.get(3).or(c.get(9)).is_some(), minutes)?
        } else {
            let minutes = c.get(5).or(c.get(11)).map_or("", |m| m.as_str());
            span(amount(minutes)?, "minutes")
        };
        Some(RepeatCue {
            period,
            linked: starts && (standalone(rest) || clause.ends_with("고 ")),
            compact: starts && pat.ko_compact_report.is_match(rest.trim_end()),
            described: pat.ko_adnominal.is_match(rest),
        })
    });
    let en = pat.en_every.captures_iter(clause).filter_map(move |c| {
        let whole = c.get(0)?;
        let before = clause.get(..whole.start())?;
        let period = match c.get(6).map(|m| m.as_str()) {
            Some("hourly") => span(1.0, "hours"),
            Some(_) => span(30.0, "minutes"),
            None if c.get(3).is_some() => {
                hours_and_minutes(amount(group(&c, 1))?, c.get(5).is_some(), group(&c, 4))?
            }
            None => span(amount(group(&c, 1))?, "minutes"),
        };
        Some(RepeatCue {
            period,
            linked: before.trim().is_empty() && standalone(clause.get(whole.end()..)?),
            compact: false,
            described: pat.en_descriptive.is_match(before),
        })
    });
    ko.chain(en)
        .filter(|cue| (EVERY_MIN_MS..=EVERY_MAX_MS).contains(&cue.period))
}

/// A cadence shares the speaker's commitment when they say it in that clause, or in the
/// immediately following clause if the cadence leads it. A compact cadence is itself a promise.
fn repeat_commit(pat: &Patterns, clauses: &[&str], i: usize, cue: &RepeatCue) -> bool {
    cue.compact
        || clauses.get(i).is_some_and(|clause| commits(pat, clause))
        || (cue.linked
            && clauses.get(i + 1).is_some_and(|next| {
                !negated(next) && !ends_repeat(pat, next) && commits(pat, next)
            }))
}

/// The first end of work `clause` names, as said: a rule's condition (`끝나면`, `once ci passes`)
/// or one only the model decides on (`빌드 후에`, `when it wraps up`).
fn condition_in<'t>(pat: &'t Patterns, clause: &'t str) -> Option<&'t str> {
    ko_when(pat, clause)
        .chain(pat.en_when.find_iter(clause))
        .chain(pat.cond.find_iter(clause))
        .min_by_key(regex::Match::start)
        .map(|m| m.as_str().trim())
}

/// The cues `text` (a candidate sentence, masked) names, in the order said: each time of day or
/// delay ending ahead within reach, each repeat within bounds, and one end of work. These are the
/// only follow-ups the model may confirm, with the times and periods computed here; who commits
/// to them, in what tense and whether at all is left to the model.
pub(super) fn cues(text: &str, now: i64, zone: &TimeZone) -> Vec<Kind> {
    let Some(pat) = patterns() else {
        return Vec::new();
    };
    let mut found: Vec<Kind> = Vec::new();
    for sentence in sentences(&normal(text)) {
        for clause in clauses(pat, &sentence) {
            let kinds = due(pat, clause, now, zone, false)
                .into_iter()
                .map(Kind::By)
                .chain(repeat_cues(pat, clause).map(|cue| Kind::Every(cue.period)))
                .chain(condition_in(pat, clause).map(|_| Kind::When));
            for kind in kinds {
                if !found.contains(&kind) {
                    found.push(kind);
                }
            }
        }
    }
    found
}

/// The words of the end of work [`cues`] finds in `text`, as said, to tell the model which
/// condition it decides on.
pub(super) fn condition(text: &str) -> Option<String> {
    let pat = patterns()?;
    sentences(&normal(text)).iter().find_map(|sentence| {
        clauses(pat, sentence)
            .into_iter()
            .find_map(|clause| condition_in(pat, clause))
            .map(|said| one_line(said, CONDITION_MAX))
    })
}

/// The sentences of `text` the model reads: each naming a time, a delay, a repeat or the end of
/// something, whatever its verb or tense. The caller reads each complete sentence and applies
/// the model request limits. Only [`super::judge::Disclosed`] cuts them for the model, from
/// masked text.
pub(super) fn candidates(text: &str) -> Vec<String> {
    let Some(pat) = patterns() else {
        return Vec::new();
    };
    sentences(&normal(text))
        .into_iter()
        .filter(|s| {
            pat.clock.is_match(s)
                || pat.ko_hour.captures_iter(s).any(|c| c.get(2).is_none())
                || pat
                    .en_hour
                    .captures_iter(s)
                    .any(|c| c.get(1).is_some() || c.get(4).is_some())
                || pat
                    .ko_after
                    .captures_iter(s)
                    .any(|c| c.get(1).is_some() || c.get(3).is_some())
                || pat.en_after.is_match(s)
                || pat.ko_every.is_match(s)
                || pat.en_every.is_match(s)
                || condition_in(pat, s).is_some()
        })
        .map(|s| s.trim().to_string())
        .collect()
}
