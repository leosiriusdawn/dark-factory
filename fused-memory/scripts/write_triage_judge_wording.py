"""The judge system-prompt wordings an eval may run under.

plans/write-triage-flip-readiness-prd.md §11 D16 makes the judge's wording an
eval axis, {shipped, pre-ψ}, measured on the production call (task 6151).
:func:`judge_wording` swaps ``write_triage_judge.JUDGE_SYSTEM_PROMPT``, the
module global every provider arm of the shipped ``_call_llm`` reads at call
time, so shipped code is untouched and the request path stays the real one.
A lever replay (task 7519) may instead hold an unregistered candidate prompt
in force through :func:`judge_system_prompt`; such a prompt never joins
:data:`SELECTABLE_WORDINGS`.

The override is PROCESS-GLOBAL: a caller runs one wording at a time, and the
context manager refuses to nest rather than let two wordings interleave.

:data:`PROMPTS_WHILE_PSI_SHIPPED` freezes what each wording sent while ψ was
shipped, the era the committed π and π2 populations measured.

``psi`` is the prompt shipped from task 6149 (ψ) until task 7155's step-8,
kept selectable, though off the D16 axis, for task 9045's 2x2 judge arms.
``f3p`` is the F3' prompt shipped from that step until task 15751, kept
selectable on the same terms: it is the baseline of the M3 lever study and of
the arbiter runs paired with task 15751's prompt.

Every historical prompt renders :data:`EXEMPLARS_THROUGH_F3P`, never the live
``JUDGE_EXEMPLARS``, so growing the shipped worked examples leaves history as
it was sent.
"""
from __future__ import annotations

import contextlib
import hashlib
from collections.abc import Iterator, Mapping
from types import MappingProxyType

from fused_memory.server import write_triage_judge
from fused_memory.server.write_triage_judge import (
    JUDGE_REPLY_SHAPE,
    JudgeExemplar,
    render_judge_exemplars,
)

WORDING_SHIPPED = 'shipped'
WORDING_PRE_PSI = 'pre-psi'
WORDINGS = (WORDING_SHIPPED, WORDING_PRE_PSI)
WORDING_PSI = 'psi'
WORDING_F3P = 'f3p'
#: The wordings :func:`judge_wording` can hold in force: :data:`WORDINGS`, the
#: D16 axis with one population fixture report per member, plus ψ and F3'.
SELECTABLE_WORDINGS = (*WORDINGS, WORDING_PSI, WORDING_F3P)

#: The shipped prompt as imported, before any override can be in force.
_SHIPPED = write_triage_judge.JUDGE_SYSTEM_PROMPT

_GREENHOUSE = 'The greenhouse thermostat is calibrated in Fahrenheit.'

#: The worked examples every prompt up to and including F3' was sent with.
EXEMPLARS_THROUGH_F3P: tuple[JudgeExemplar, ...] = (
    JudgeExemplar(
        entry='Setpoints for the glasshouse heater are entered in degrees F.',
        candidate=_GREENHOUSE,
        verdict='restates',
    ),
    JudgeExemplar(
        entry=(
            'Glasshouse setpoints are entered in degrees F, and the display '
            'rounds to the nearest whole degree.'
        ),
        candidate=_GREENHOUSE,
        verdict='amends',
    ),
    JudgeExemplar(
        entry='The greenhouse thermostat was replaced in March after its relay failed.',
        candidate=_GREENHOUSE,
        verdict='distinct',
    ),
    JudgeExemplar(
        entry='The greenhouse thermostat reads only in Celsius; it has no Fahrenheit mode.',
        candidate=_GREENHOUSE,
        verdict='contests',
    ),
)

#: ``JUDGE_SYSTEM_PROMPT`` as of 16794cdd1d^1, the commit before ψ. The
#: definition text and the worked examples are frozen here; the reply shape
#: and the exemplar layout are the live ones, which have not changed since.
PRE_PSI_JUDGE_SYSTEM_PROMPT = f"""\
You classify the RELATIONSHIP between a new memory entry and a small set of \
existing entries retrieved as its closest matches. You do not decide which \
entry is correct, and you do not merge, rewrite or rank them.

Answer with exactly one of these four words:

- "distinct" — no candidate makes the same core claim as the new entry. \
Shared wording alone neither makes a match nor rules one out.
- "restates" — the new entry asserts what a candidate already asserts, adding \
nothing new. A paraphrase restates.
- "amends" — the new entry asserts what a candidate asserts AND adds \
something the candidate does not have: a detail, a scope, a later \
observation, a correction of degree.
- "contests" — the new entry asserts something that CANNOT be true at the \
same time as a candidate. Use this only for a genuine incompatibility, not \
for a difference in emphasis, scope, or point in time — two entries \
describing different situations, or the same situation at different times, \
are not in conflict. You are DETECTING a contradiction so a human or a \
downstream gate can adjudicate it; you are NOT deciding which side is true, \
and nothing you say here deletes or edits anything.

Find the candidate whose core claim the new entry shares (or, for \
"contests", contradicts), answer about THAT candidate, and name it by its \
id: the verdict is filed against the candidate you name and no other. \
Answer "distinct", naming none, only when no candidate qualifies. Between \
"amends" and "contests", prefer "amends" — a genuine incompatibility is a \
last resort, not a default reading.

Worked examples:

{render_judge_exemplars(EXEMPLARS_THROUGH_F3P)}

Reply with a bare JSON object and nothing else:

{JUDGE_REPLY_SHAPE}\
"""

#: ``JUDGE_SYSTEM_PROMPT`` as of 16794cdd1d (ψ, ruling C1''), the prompt the
#: committed π and π2 populations' shipped arms measured. Frozen as
#: pre-ψ is.
PSI_JUDGE_SYSTEM_PROMPT = f"""\
You classify the RELATIONSHIP between a new memory entry and a small set of \
existing entries retrieved as its closest matches. You do not decide which \
entry is correct, and you do not merge, rewrite or rank them.

Answer with exactly one of these four words:

- "distinct" — no candidate makes the same core claim as the new entry. \
Shared wording alone neither makes a match nor rules one out.
- "restates" — the new entry asserts what a candidate already asserts, adding \
nothing new. A paraphrase restates.
- "amends" — the new entry asserts what a candidate asserts AND adds \
something the candidate does not have: a detail, a scope, a later \
observation — without saying the candidate is wrong.
- "contests" — the new entry addresses the same claim or subject as a \
candidate and says it is wrong, outdated or different, explicitly or \
implicitly — not when it merely restates it, and not when it agrees and \
only adds to it. You are DETECTING a contradiction so a human or a \
downstream gate can adjudicate it; you are NOT deciding which side is true, \
and nothing you say here deletes or edits anything.

Find the candidate whose core claim the new entry shares (or, for \
"contests", contradicts), answer about THAT candidate, and name it by its \
id: the verdict is filed against the candidate you name and no other. \
Answer "distinct", naming none, only when no candidate qualifies.

Worked examples:

{render_judge_exemplars(EXEMPLARS_THROUGH_F3P)}

Reply with a bare JSON object and nothing else:

{JUDGE_REPLY_SHAPE}\
"""

#: ``JUDGE_SYSTEM_PROMPT`` as of 326b773226 (F3', task 7155), shipped until
#: task 15751: the prompt the M3 lever study's baseline arms measured
#: (plans/write-triage-m3-levers.md). Frozen as pre-ψ is.
F3P_JUDGE_SYSTEM_PROMPT = f"""\
You classify the RELATIONSHIP between a new memory entry and a small set of \
existing entries retrieved as its closest matches. You do not decide which \
entry is correct, and you do not merge, rewrite or rank them.

Answer with exactly one of these four words:

- "distinct" — no candidate makes the same core claim as the new entry. \
Shared wording alone neither makes a match nor rules one out.
- "restates" — the new entry asserts what a candidate already asserts and \
adds nothing a reader of that candidate would need: no new number, condition, \
cause, fix, caveat or newer state. A paraphrase that adds nothing restates; \
anything new makes it "amends", or "contests" if it says the candidate is \
wrong, outdated or different.
- "amends" — the new entry asserts what a candidate asserts AND adds \
something the candidate does not have: a detail, a scope, a later \
observation — without saying the candidate is wrong.
- "contests" — the new entry addresses the same claim or subject as a \
candidate and says it is wrong, outdated or different, explicitly or \
implicitly — not when it merely restates it, and not when it agrees and \
only adds to it. You are DETECTING a contradiction so a human or a \
downstream gate can adjudicate it; you are NOT deciding which side is true, \
and nothing you say here deletes or edits anything.

Find the candidate whose core claim the new entry shares (or, for \
"contests", contradicts), answer about THAT candidate, and name it by its \
id: the verdict is filed against the candidate you name and no other. \
Answer "distinct", naming none, only when no candidate qualifies.

Worked examples:

{render_judge_exemplars(EXEMPLARS_THROUGH_F3P)}

Reply with a bare JSON object and nothing else:

{JUDGE_REPLY_SHAPE}\
"""

#: The prompt each wording sent while ψ was the shipped one: what
#: ``fused-memory/calibration/write_triage_population.json`` and
#: ``write_triage_population_write_time.json`` measured. A committed artifact
#: is checked against the prompts of its own era, never the live one.
PROMPTS_WHILE_PSI_SHIPPED: Mapping[str, str] = MappingProxyType({
    WORDING_SHIPPED: PSI_JUDGE_SYSTEM_PROMPT,
    WORDING_PRE_PSI: PRE_PSI_JUDGE_SYSTEM_PROMPT,
})

_PROMPTS = {
    WORDING_SHIPPED: _SHIPPED,
    WORDING_PRE_PSI: PRE_PSI_JUDGE_SYSTEM_PROMPT,
    WORDING_PSI: PSI_JUDGE_SYSTEM_PROMPT,
    WORDING_F3P: F3P_JUDGE_SYSTEM_PROMPT,
}

#: The label of the prompt :func:`judge_system_prompt` currently holds in
#: force, if any.
_in_force: str | None = None


def system_prompt(wording: str) -> str:
    """The judge system prompt *wording* names."""
    try:
        return _PROMPTS[wording]
    except KeyError:
        raise ValueError(
            f'unknown judge wording {wording!r}; known wordings are {list(SELECTABLE_WORDINGS)}',
        ) from None


def prompt_sha256(wording: str) -> str:
    """The sha256 of *wording*'s prompt, which a report records as ``judge_system_prompt_sha256``."""
    return hashlib.sha256(system_prompt(wording).encode()).hexdigest()


@contextlib.contextmanager
def judge_system_prompt(prompt: str, *, label: str) -> Iterator[str]:
    """Hold *prompt* in force on the shipped judge; yield its sha256.

    *label* names the override in refusals. Refuses (``RuntimeError``) while
    any override is already active, whether this one or another's, and always
    restores the shipped prompt on exit.
    """
    global _in_force
    if not prompt:
        raise ValueError(f'judge prompt {label!r} is empty')
    if _in_force is not None or write_triage_judge.JUDGE_SYSTEM_PROMPT is not _SHIPPED:
        active = _in_force or 'an unrecognised override'
        raise RuntimeError(
            f'judge prompt {active!r} is already in force; refusing to enter '
            f'{label!r}, since two prompts must never interleave in one process',
        )
    _in_force = label
    write_triage_judge.JUDGE_SYSTEM_PROMPT = prompt
    try:
        yield hashlib.sha256(prompt.encode()).hexdigest()
    finally:
        write_triage_judge.JUDGE_SYSTEM_PROMPT = _SHIPPED
        _in_force = None


@contextlib.contextmanager
def judge_wording(wording: str) -> Iterator[str]:
    """Hold *wording* in force on the shipped judge; yield its prompt's sha256."""
    with judge_system_prompt(system_prompt(wording), label=wording) as sha:
        yield sha
