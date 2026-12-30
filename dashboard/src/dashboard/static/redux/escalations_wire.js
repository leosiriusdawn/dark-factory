/* escalations_wire.js — the inverse of
   dashboard/src/dashboard/data/escalations_wire.py::compact_escalations: it
   turns the compact ESCALATIONS block of /api/v2/dashboard/escalations back
   into the full rows every escalation reader expects. data.js applies it when
   ESCALATIONS lands, so window.DF_DATA.ESCALATIONS never holds the compact
   form.

   Exports: window.DF_ESCALATIONS_WIRE = { expandEscalations }
*/

function escalationsWireIsTable(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function escalationsWireExpandRow(wireRow, defaults, envelopes) {
  const { card, envelope_ix: envelopeIx, ...row } = { ...defaults, ...wireRow }
  if (!Number.isInteger(envelopeIx) || envelopeIx < 0 || envelopeIx >= envelopes.length) {
    throw new Error(
      `escalations wire: row ${JSON.stringify(row.id)} has envelope_ix ${JSON.stringify(envelopeIx)}, ` +
        `which indexes none of its ${envelopes.length} card_envelopes`,
    )
  }
  return { ...row, task: { ...envelopes[envelopeIx], value: card } }
}

function escalationsWireExpandSubsection(subsection) {
  const { row_defaults: defaults, card_envelopes: envelopes, ...rest } = subsection
  if (!escalationsWireIsTable(defaults)) {
    throw new Error(`escalations wire: subsection ${JSON.stringify(rest.id)} has no row_defaults object`)
  }
  if (!Array.isArray(envelopes)) {
    throw new Error(`escalations wire: subsection ${JSON.stringify(rest.id)} has no card_envelopes array`)
  }
  return {
    ...rest,
    escalations: rest.escalations.map((row) => escalationsWireExpandRow(row, defaults, envelopes)),
  }
}

function expandEscalations(wire) {
  if (!Array.isArray(wire.subsections)) throw new Error('escalations wire: subsections is not an array')
  return { ...wire, subsections: wire.subsections.map(escalationsWireExpandSubsection) }
}

const ESCALATIONS_WIRE_API = { expandEscalations }

if (typeof module !== 'undefined' && module.exports) {
  module.exports = ESCALATIONS_WIRE_API
}
if (typeof window !== 'undefined') {
  window.DF_ESCALATIONS_WIRE = ESCALATIONS_WIRE_API
}
