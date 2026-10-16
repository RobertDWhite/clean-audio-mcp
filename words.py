"""Profanity matching for Whisper word tokens and subtitle text.

Each tier is a list of regexes that must *fully* match a normalized token
(lowercase, surrounding punctuation stripped, apostrophes and hyphens removed).
Full-match keeps "ass" from catching "class" and "hell" from catching "hello".
"""

import re
from dataclasses import dataclass

_FWORD = [
    r"\w*fuck\w*",
    r"\w*fukk?(ed|er|ers|ing|in|s)?",
    r"mofo",
    # Whisper occasionally self-censors ("f***ing"); anything starred is
    # treated as an f-word.
    r"\w*\*+\w*",
]
_SHIT = [r"(?!shiitake)\w*shit\w*"]

TIERS: dict[str, list[str]] = {
    # Network-TV "always bleeped" words.
    "strong": _FWORD + _SHIT + [
        r"cunts?",
        r"twats?",
        r"goddam\w*",
        r"cocksuck\w*",
        r"puss(y|ies)",
    ],
    "slurs": [
        r"nigg(a|as|az|er|ers|ah)",
        r"fags?|faggots?",
        r"retards?|retarded",
        r"spics?",
        r"kikes?",
        r"chinks?",
        r"wetbacks?",
        r"trann(y|ies)",
    ],
    # Usually muted for broadcast; kept separate so it can be left in.
    "mild": [
        r"damn(ed|it|s)?|dammit",
        r"hell|hells|hellhole",
        r"ass|asses|arse|arses",
        r"(ass|arse)hole\w*",
        r"(jack|dumb|smart|bad|fat|kick|lard|candy)ass(es)?",
        r"ass(wipe|hat|kicking|kisser|clown)s?",
        r"bitch\w*",
        r"bastards?",
        r"piss(ed|es|ing|y|er)?",
        r"crap|crappy",
        r"dicks?|dickhead\w*",
        r"pricks?",
        r"douche\w*",
        r"tits|titties",
        r"sluts?|slutty",
        r"whores?|whoring",
        r"skank\w*",
        r"bollocks",
    ],
    # Exclamatory use of religious names. Off by default.
    "religious": [
        r"god|gods",
        r"jesus",
        r"christ|christs",
        r"jeez|geez|jeezy",
    ],
    # Narrow subsets of "strong" for lighter edits, e.g. tiers=["fword", "shit"].
    "fword": _FWORD,
    "shit": _SHIT,
}

DEFAULT_TIERS = ["strong", "slurs", "mild"]

_STRIP = re.compile(r"^[^\w*]+|[^\w*]+$")
# Contractions that collapse into a listed word once the apostrophe goes.
_CONTRACTIONS = {"he'll", "she'll", "we'll", "i'll", "it'll", "who'll"}
_DAMN = re.compile(TIERS["mild"][0])


def normalize(token: str) -> str:
    token = _STRIP.sub("", token.strip().lower())
    return token.replace("'", "").replace("’", "").replace("-", "")


@dataclass
class Matcher:
    tiers: list[str]
    extra: list[str]
    allow: set[str]

    def __post_init__(self):
        unknown = [t for t in self.tiers if t not in TIERS]
        if unknown:
            raise ValueError(f"unknown tier(s) {unknown}; choose from {list(TIERS)}")
        self._rx: list[tuple[str, re.Pattern]] = []
        for tier in self.tiers:
            for pat in TIERS[tier]:
                self._rx.append((tier, re.compile(pat)))
        for word in self.extra:
            pat = word if any(c in word for c in "\\[]()*+?|") else re.escape(normalize(word))
            self._rx.append(("custom", re.compile(pat)))
        self.allow = {normalize(w) for w in self.allow}

    def tier_of(self, token: str) -> str | None:
        norm = normalize(token)
        if not norm or norm in self.allow:
            return None
        raw = _STRIP.sub("", token.strip().lower()).replace("’", "'")
        if "'" in raw and raw in _CONTRACTIONS:
            return None
        for tier, rx in self._rx:
            if rx.fullmatch(norm):
                return tier
        return None

    def match_sequence(self, tokens: list[str]) -> list[str | None]:
        """Tier per token, with "god damn" split across two tokens promoted to
        strong regardless of whether the religious tier is on."""
        tiers = [self.tier_of(t) for t in tokens]
        if "strong" in self.tiers:
            norms = [normalize(t) for t in tokens]
            for i in range(len(tokens) - 1):
                if norms[i] == "god" and _DAMN.fullmatch(norms[i + 1]):
                    tiers[i] = tiers[i + 1] = "strong"
        return tiers


_WORD = re.compile(r"[A-Za-z*][A-Za-z*'’]*(?:-[A-Za-z*']+)*")


def find_in_text(matcher: Matcher, text: str) -> list[str]:
    """Matched words in free text (subtitle cues)."""
    tokens = _WORD.findall(text)
    return [tok for tok, tier in zip(tokens, matcher.match_sequence(tokens)) if tier]


def redact_text(matcher: Matcher, text: str, mask: str = "—") -> str:
    tokens = list(_WORD.finditer(text))
    tiers = matcher.match_sequence([m.group(0) for m in tokens])
    out, pos = [], 0
    for m, tier in zip(tokens, tiers):
        if tier:
            out.append(text[pos : m.start()])
            out.append(mask)
            pos = m.end()
    out.append(text[pos:])
    return "".join(out)
