# Authored BTS Adapter Integration Fixture (`BTS_FIXTURE`)

This directory holds a tiny, hand-authored two-day fixture (`2025-01-01` and `2025-01-02`) for synthetic carrier **`ZZ`**, built strictly per [docs/sources.md](../../../docs/sources.md) §Fixture recipe.

- **Not public BTS microdata:** Zero copied US DOT / BTS rows, zero real passenger or airline records.
- **Provenance label:** Always carries `source_system = "BTS_FIXTURE"` and reduced-calendar test identity (`2025-01-01`, `2025-01-02`) — never allowed to satisfy real full-month `BTS` claims.
- **Edge cases covered:** UTF-8 BOM, representative alias `REPORTING_AIRLINE`, trailing empty header/column, clock `0030`, unpadded `55` (`0055`), `2400`, leading-zero flight number `0042`, early arrival `-5.00`, `14.00`, `15.00`, missing delay (`UNKNOWN`), cancelled (`1.00`), diverted (`1.00`), lawful unused column (`Tail_Number`), inert `readme.html`, and 1 exact duplicate replay row.
