//! Approximate resolution dates per relationship family, for hold-APR math.
//!
//! Port of `src/arbbot/exec/resolve_dates.py`. Lives in arb-core because more
//! than one binary needs it and they must not disagree: the trader uses it to
//! decide whether a crossing clears the APR bar, and the dashboard uses it to
//! report the APR of the trade that resulted. Two copies of this table would
//! mean the dash could disagree with the engine about what a trade was worth.
//!
//! Some events have no officially-fixed date far in advance (TIME Person of
//! the Year is announced ~2nd week of December; the French 2027 presidential
//! date is not set yet). Kalshi's `expected_expiration_time` is a conservative
//! year-end close, which UNDERSTATES time-to-resolution and so overstates APR.
//! These are curated best estimates, flagged `estimated` so a derived APR can
//! be shown as speculative rather than exact.

/// (relationship-id prefix, approximate resolve date, estimated?).
///
/// Python takes the FIRST prefix hit, not the longest, so order is
/// significant — keep it identical to `_RULES`.
const RULES: &[(&str, &str, bool)] = &[
    ("xvus-time-poty-26", "2026-12-09", true),
    ("xvus-france-pres-27", "2027-05-04", true),
    ("xvus-brazil-pres-26", "2026-10-25", true),
    ("xvus-nobel-peace-26", "2026-10-09", true),
    ("xvus-fedcut-26", "2026-12-31", false),
    ("xvus-btcmax-26-31", "2026-12-31", false),
    // Added 2026-07-31 (Geoff). The DECEMBER rung only, and the prefix is
    // deliberately narrow enough to say so: `xvus-btc150k-ladder-12-31` cannot
    // match `-07-31-2026` or `-08-31-2026`, which stay undated.
    //
    // This is the kalshi + polymarket_us case the comment below warns about,
    // taken knowingly: it WIDENS the armed take-take set by this one pair.
    // What makes December the one to date is that the APR bar still filters
    // there. `years_to` floors the horizon at ONE DAY, so a rung resolving
    // today reads a 2c edge on 50c as ~730%/yr and clears any bar that exists;
    // at five months the same edge reads ~9.5%/yr against a ~10% bar, which is
    // a hurdle doing real work. The two near-dated rungs are left undated for
    // exactly that reason, not by oversight.
    //
    // Not `estimated`: Kalshi's own rung is "Above $149,999.99 before the day
    // after the slug date", so 2026-12-31 is the market's stated bound rather
    // than a curated guess.
    //
    // DIVERGES from `src/arbbot/exec/resolve_dates.py` on purpose. That file is
    // frozen (not modified, not run) and the header's "keep it identical" rule
    // predates the freeze; the ordering rule it exists to protect is unaffected,
    // since no other prefix here matches this family.
    ("xvus-btc150k-ladder-12-31", "2026-12-31", false),
    // Added 2026-07-29 with the maker APR hurdle: an id with no date here gets
    // NO hurdle, and this family was quoting without one. The date is READ OFF
    // the relationship's own Kalshi legs — the same December-2026 FOMC decision
    // as `xvus-fedcut-26` above, reached through Kalshi's own ladder
    // (`KXFED-26DEC-T3.75` implies `-T3.50`) — so it is not `estimated`.
    //
    // A DATE HERE IS NOT ONLY A HURDLE. `taketake::detect` refuses a family
    // with no date (`Skip::NoResolveDate`, taketake.rs:476), which the engine
    // swallows silently, so adding one can WIDEN the armed auto-execution set.
    // This entry cannot: the relationship is `implies` with two KALSHI legs, so
    // `leg_market(rel, Venue::PolymarketUs)` is None and `detect` stops at
    // `Skip::NoBook` whatever the date. Anything added here with a
    // kalshi + polymarket_us pair DOES widen it and is a separate decision —
    // see `the_dated_families_that_were_quoting_unhurdled_now_resolve`.
    ("kalshi-fed-dec26", "2026-12-31", false),
    // Added 2026-09-23 (Claude, chaperone mandate). These four families were
    // the whole `[other]` topic — 77 human-vetted pairs quoting with NO maker
    // hurdle, held back only by the $30 default topic budget, which cannot be
    // raised safely while nothing prices their hold. Each date is read off
    // the pair's own legs. Heisman and Oscars sit a day or two after the
    // ceremony (unmeasured settlement, months out, so the pad costs nothing);
    // TSLA is on the report day, see its own note:
    //
    // * Heisman: PM-US slug `tec-cfb-heisman-2026-12-13`, the ceremony; Kalshi
    //   (`KXHEISMAN-27`, "the 2026-2027 season") closes at year end.
    // * Oscars: PM-US slug `tac-oscars-03-14-2027`, the 99th Academy Awards;
    //   Kalshi `KXOSCARPIC-27` closes 2027-12-31 as a conservative bound.
    // * TSLA Q3 deliveries: Tesla reports Q3 deliveries in the first days of
    //   October; Kalshi `KXTSLA-26OCTDELIV` closes 2027-01-30 as a bound.
    // * Aliens: both legs' own deadline, "before Jan 1, 2027" — not estimated.
    //
    // Like the btc150k rung above, dating a kalshi + polymarket_us family also
    // admits it to armed take-take. Taken knowingly: every one is vetted, and
    // they remain inside the `[other]` topic budget.
    ("xvus-heisman-26", "2026-12-15", true),
    ("xvus-oscars-bestpic-27", "2027-03-16", true),
    // Dated ON THE EVENT DAY since 2026-10-24, like every data-release family
    // below. The "+2 days" padding that used to sit here was measured against
    // the venues' own payouts (85 settled baskets): Kalshi and PM-US both
    // paid within 0.5–6.4 hours of the TSLA report, the September CPI print
    // and the Nobel announcement, and the cash was spendable in the same
    // 15-minute equity sample. Two phantom days on a d-day horizon scale APR
    // by d/(d+2): a third at one day out, seven eighths at fourteen, so the
    // 50% floor was really demanding 57–150% on exactly the families that
    // clear it. `years_to` still floors the horizon at one day, which covers
    // the release morning itself.
    ("xvus-tsla-q3-deliv", "2026-10-02", true),
    ("xvus-aliens-26-12-31", "2027-01-01", false),
    // Added 2026-09-23 with the bestai pairs' allowlisting (Geoff delegated the
    // equivalence call). PM US snapshots the Arena leaderboard Dec 31 12:00 PM
    // ET; Kalshi closes trading 2026-12-31T15:00Z but its expiration runs to
    // 2027-01-31. Dated a few days past the snapshot, so APR errs low: an
    // undated pair would quote with NO hurdle at all.
    ("xvus-bestai-26dec", "2027-01-05", true),
    // Added 2026-09-24 (Claude; Geoff delegated equivalence and asked for the
    // Fed markets, whose basis blips around Fed speakers). One pair per outcome
    // of each FOMC decision, Kalshi `KXFEDDECISION-26OCT/-26DEC` against PM-US
    // `rdc-usfed-fomc-2026-10-28-*` / `-12-09-*`. Kalshi settles on the
    // decision; PM-US's endDate (2026-11-12 for October) is a settlement-report
    // bound. Dated on the decision day (see the TSLA note above); `estimated`
    // because PM-US's payout lag for FOMC has not been measured yet. Like
    // every kalshi + polymarket_us family here, dating admits these to armed
    // take-take, and here that is the point.
    ("xvus-fedmtg-26oct", "2026-10-28", true),
    ("xvus-fedmtg-26dec", "2026-12-09", true),
    // Added 2026-10-02 (Claude; Geoff: "lets onboard cpi and gdp"). Strike-
    // for-strike pairs on the September CPI prints (headline and core, MoM
    // and YoY; BLS release 2026-10-14 08:30 ET) and the Q3 GDP advance
    // estimate. Dated on the release day (see the TSLA note above). GDP's
    // venues disagree on the release day — PM-US "currently scheduled for
    // October 29", Kalshi closes 2026-10-30 08:29 ET — so it is dated off the
    // later one. PM-US endDates (10-29, 11-13) are settlement-report bounds,
    // as with FOMC.
    ("xvus-cpi-26sep", "2026-10-14", true),
    ("xvus-gdp-26q3", "2026-10-30", true),
    // Added 2026-10-22 (Claude, agent greenlight under the verdict-only
    // gate). The October rollover of the CPI MoM and core MoM ladders (BLS
    // release 2026-11-10 08:30 ET; Kalshi has not listed October YoY) and the
    // October payrolls print (BLS Employment Situation 2026-11-06 08:30 ET).
    // Dated on each release day like the September CPI row.
    ("xvus-cpi-26oct", "2026-11-10", true),
    ("xvus-nfp-26oct", "2026-11-06", true),
    // Added 2026-10-30 (Claude, agent greenlight). Dated on each announcement:
    // the BLS October Employment Situation, the BBWAA awards (Rookie of the
    // Year 11-09, MVP 11-12, per MLB's schedule), NFL Honors, the 99th Oscars
    // with the Best Picture row's pad, Spotify Wrapped (PM-US event end; the
    // day is not announced) and GTA VI's scheduled release. A GTA VI delay past
    // 11-19 settles the 11-19 rung No on the day and leaves the 12-31 rung
    // open, so its date is the expected hold, not the bound.
    ("xvus-u3-26oct", "2026-11-06", true),
    ("xvus-mlb-26-roy", "2026-11-09", true),
    ("xvus-mlb-26-mvp", "2026-11-12", true),
    ("xvus-nfl-27", "2027-02-15", true),
    ("xvus-oscars-bestactor-27", "2027-03-16", true),
    ("xvus-oscars-bestactress-27", "2027-03-16", true),
    ("xvus-spotify-26", "2026-12-03", true),
    ("xvus-gta6-26", "2026-11-19", true),
    // Both legs' own deadlines, "before Jan 1, 2027" on Kalshi.
    ("xvus-cryptoleg-26-12-31", "2027-01-01", false),
    ("xvus-gashi-26", "2027-01-01", false),
    // Each leg's own deadline: BTC's 2027-01-01 00:00 ET print, the year-end
    // AAA, Fed and Putin-Zelenskyy windows, and AAA's 11-30 figure (Kalshi
    // expires 12-01 05:15Z on the monthly max and min).
    ("xvus-btcye-26", "2027-01-01", false),
    ("xvus-gaslo-26", "2027-01-01", false),
    ("xvus-fedgt25-26", "2027-01-01", false),
    ("xvus-putzel-26", "2027-01-01", false),
    ("xvus-gas-26nov", "2026-12-01", false),
    // Scheduled announcements, dated the day after: Grammy nominations 11-16
    // 07:45 ET, the CMA show 11-18 20:00 ET, Oscar nominations 2027-01-21,
    // the Grammys 2027-02-07. House and Senate Republicans elect their leaders
    // 11-10. Senate Democrats have not set a date: AP expected their vote the
    // week after Election Day, other reporting early December. The
    // majority-leader row takes the later 12-10, which understates APR if the
    // vote comes first, and entries stop at 11-10 either way. The Speaker is the
    // 2027-01-03 floor vote. A Billboard No waits for Kalshi's expiry: 11-28
    // for the Hot 100 window, 12-27 for the album market. Google's Year in
    // Search fell 12-10 in 2024 and 12-04 in 2025.
    ("xvus-grammynom-27", "2026-11-17", true),
    ("xvus-cma-26", "2026-11-19", true),
    ("xvus-oscarnom-27", "2027-01-22", true),
    ("xvus-grammy-27", "2027-02-08", true),
    ("xvus-cong120-hrmin", "2026-11-11", true),
    ("xvus-cong120-senmin", "2026-11-11", true),
    ("xvus-cong120-senmaj", "2026-12-10", true),
    ("xvus-cong120-speaker", "2027-01-04", true),
    ("xvus-bbsong-26nov28", "2026-11-28", true),
    ("xvus-bbalbum-26", "2026-12-27", true),
    ("xvus-gsearch-26", "2026-12-10", true),
    ("xvus-bestai-26nov", "2026-12-01", true),
    // The November BLS releases (Employment Situation 12-04, CPI 12-10, both
    // 08:30 ET) are dated on the release day, as above. Evening and next-day
    // reveals are dated the day after: The Game Awards 12-10, Golden Globe
    // nominations 12-07, the Globes 2027-01-10. Elections take the midterm
    // rows' three days for the count: Taipei 11-28, Louisiana's House seats
    // 12-12. Chicago is dated off the April runoff, which a field this wide
    // makes likely; an outright first-round win on 2027-02-23 settles sooner,
    // so the date can only understate APR.
    ("xvus-cpi-26nov", "2026-12-10", true),
    ("xvus-nfp-26nov", "2026-12-04", true),
    ("xvus-u3-26nov", "2026-12-04", true),
    ("xvus-tga-26", "2026-12-11", true),
    ("xvus-globesnom-27", "2026-12-08", true),
    ("xvus-globes-27", "2027-01-11", true),
    ("xvus-taipei-26", "2026-12-01", true),
    ("xvus-lahouse-26", "2026-12-15", true),
    ("xvus-chimayor-27", "2027-04-09", true),
    // The 32nd Critics Choice Awards are 2027-01-03 (nominations 12-04), dated
    // the day after. The Q4 GDP advance estimate takes its release day.
    ("xvus-cca-27", "2027-01-04", true),
    ("xvus-gdp-26q4", "2027-01-28", true),
    // The December BLS releases (Employment Situation 01-08, CPI and Real
    // Earnings 01-13, all 08:30 ET), the 2027 FOMC decisions, the 12-31 AAA
    // figure and the December Treasury par yields, each on its own day.
    ("xvus-cpi-26dec", "2027-01-13", true),
    ("xvus-wages-26dec", "2027-01-13", true),
    ("xvus-nfp-26dec", "2027-01-08", true),
    ("xvus-u3-26dec", "2027-01-08", true),
    ("xvus-fedmtg-27jan", "2027-01-27", true),
    ("xvus-fedmtg-27mar", "2027-03-17", true),
    ("xvus-fedmtg-27apr", "2027-04-28", true),
    ("xvus-fedmtg-27jun", "2027-06-09", true),
    // The other central banks' next meetings, each on its decision day. The
    // Bank of Japan's falls on 01-22 Tokyo time.
    ("xvus-cb-boj-27jan", "2027-01-22", true),
    ("xvus-cb-boc-27jan", "2027-01-27", true),
    ("xvus-cb-bcb-27jan", "2027-01-27", true),
    ("xvus-cb-boe-27feb", "2027-02-04", true),
    ("xvus-cb-banxico-27feb", "2027-02-11", true),
    // Neither company has set its fourth-quarter date; these are PM-US's.
    ("xvus-nvda-27feb", "2027-02-25", true),
    ("xvus-ant-27feb", "2027-02-26", true),
    // Added 2027-01-01. Each macro print on its release day: the Bank of Israel
    // 01-04, ISM manufacturing 01-05, South Korea's unemployment 01-12 18:00 ET,
    // the Fed's January dissent count with its statement, the Bank of Russia
    // 02-12. The year-end fed funds range is read at 23:59 ET on 2027-12-31.
    // SpaceX and Anthropic (fiscal 2027, reported early 2028) take PM-US's
    // dates.
    ("xvus-cb-boi-27jan", "2027-01-04", true),
    ("xvus-ism-mfg-26dec", "2027-01-05", true),
    ("xvus-krunemp-26dec", "2027-01-12", true),
    ("xvus-fomcdissent-27jan", "2027-01-27", true),
    ("xvus-cb-cbr-27feb", "2027-02-12", true),
    ("xvus-fedfunds-27dec", "2028-01-01", false),
    ("xvus-spcx-26q4", "2027-02-18", true),
    ("xvus-ant-fy27", "2028-02-25", true),
    ("xvus-gas-26dec", "2027-01-01", false),
    ("xvus-dsl-26dec", "2027-01-01", false),
    // Weekly prints, each on its publication day: the Arena leaderboard 12-21,
    // Netflix's Top 10 on 12-22, IMF PortWatch on the Tuesday after the week it
    // counts, and Billboard's chart dated 01-02 on 12-29.
    ("xvus-bestai-wk26dec21", "2026-12-21", false),
    ("xvus-nflx-26dec22", "2026-12-22", false),
    ("xvus-hormuz-26dec20", "2026-12-22", false),
    ("xvus-hormuz-26dec27", "2026-12-29", false),
    ("xvus-bbw-27jan02", "2026-12-29", true),
    // Rotten Tomatoes scores: both venues read the Tomatometer at 10:00 ET on
    // the Monday named in the id.
    ("xvus-rt-avedoo-26dec21", "2026-12-21", false),
    ("xvus-rt-dune3-26dec21", "2026-12-21", false),
    ("xvus-rt-werwul-26dec28", "2026-12-28", false),
    ("xvus-rt-artifi-27jan11", "2027-01-11", false),
    ("xvus-ust-26dec", "2026-12-31", false),
    // Awards. The other Oscar categories share the Best Picture row's pad. The
    // leagues announce their awards one at a time after the regular season, so
    // those rows take the PM-US event's date, which can only understate APR.
    // The All-Star row ends with the injury replacements, on game day.
    ("xvus-oscars-27", "2027-03-16", true),
    ("xvus-nba-27-allstar", "2027-02-21", true),
    ("xvus-nba-27-mvp", "2027-05-17", true),
    ("xvus-nba-27", "2027-06-18", true),
    ("xvus-nhl-27", "2027-06-09", true),
    ("xvus-nfldraft-27", "2027-04-30", true),
    ("xvus-naismith-27", "2027-04-05", true),
    ("xvus-ballondor-27", "2027-10-31", true),
    ("xvus-sbads-27", "2027-02-15", true),
    ("xvus-sbsetlist-27", "2027-02-15", true),
    ("xvus-time-poty-27", "2027-12-10", true),
    // Added 2027-01-01, each the day after its announcement: the Steam Awards
    // (winners 01-02 13:00 ET), BAFTA nominations 01-19 and the ceremony 02-21,
    // the World Happiness Report 03-20. Spotify has not dated Wrapped 2027 (it
    // came out 12-03 in 2025). The Times does not announce its restaurant list
    // (2026: about 05-12); the row is PM-US's deadline, after which it pays No.
    ("xvus-steam-26", "2027-01-03", true),
    ("xvus-baftanom-27", "2027-01-20", true),
    ("xvus-bafta-27", "2027-02-22", true),
    ("xvus-whr-27", "2027-03-21", true),
    ("xvus-nyt100-27", "2027-06-30", true),
    ("xvus-spotify-27", "2027-12-03", true),
    // Elections take three days for the count, off the runoff where there can be
    // one: Serbia 01-17 at the latest, Tampa 04-27, Jacksonville 05-18, Mississippi's
    // primaries 08-31, Louisiana 11-20, Argentina 11-21, Houston 12-11.
    // Greece has not called its election; its row is PM-US's latest date. The
    // nominee rows precede the general-election rows they share a prefix with.
    ("xvus-srbpres-26", "2027-01-20", true),
    ("xvus-chiround1-27", "2027-03-17", true),
    ("xvus-estparl-27", "2027-03-10", true),
    ("xvus-wicourt-27", "2027-04-09", true),
    ("xvus-finparl-27", "2027-04-21", true),
    ("xvus-tampamayor-27", "2027-04-30", true),
    ("xvus-jaxmayor-27", "2027-05-21", true),
    ("xvus-denvermayor-27", "2027-06-04", true),
    ("xvus-kcmayor-27", "2027-06-25", true),
    ("xvus-mexdep-27", "2027-06-09", true),
    ("xvus-grcparl-27", "2027-07-28", true),
    ("xvus-sen27-mnnom", "2027-08-13", true),
    // The special general election itself, after its nominee row.
    ("xvus-sen27-mn", "2027-11-05", true),
    ("xvus-gov27-msnom", "2027-09-03", true),
    ("xvus-nashvillemayor-27", "2027-09-12", true),
    ("xvus-gov27-kynom", "2027-05-21", true),
    ("xvus-gov27-la", "2027-11-23", true),
    ("xvus-gov27", "2027-11-05", true),
    ("xvus-govcombo-27", "2027-11-23", true),
    ("xvus-columbusmayor-27", "2027-11-05", true),
    ("xvus-houstonmayor-27", "2027-12-14", true),
    ("xvus-argpres-27", "2027-11-24", true),
    // Added 2027-01-01, three days for the count and off the runoff where there
    // can be one. Nigeria votes 01-16, a runoff within 21 days. Mongolia's snap
    // election is 02-25, a second round within two weeks. Anchorage (04-06, by
    // mail) runs off in May, Colorado Springs about 05-18, Orlando in early
    // December. Salt Lake City's canvass is two weeks after 11-02.
    ("xvus-ngapres-27", "2027-02-09", true),
    ("xvus-mngpres-27", "2027-03-14", true),
    ("xvus-anchoragemayor-27", "2027-05-21", true),
    ("xvus-cospringsmayor-27", "2027-05-21", true),
    ("xvus-slcmayor-27", "2027-11-19", true),
    ("xvus-orlandomayor-27", "2027-12-10", true),
    // 2028. The early-state primaries run 01-22 to 02-29 and share the last
    // one's date. Nominations are dated at the end of the convention window.
    // Both venues settle the November races on media calls, except the winner by
    // name, which Kalshi pays at the inauguration. The Supreme Court row is the
    // contracts' own deadline.
    // Super Tuesday (California, Texas) and Pennsylvania's 04-25 primary come
    // after the early states; their rows precede the shared one. Taiwan votes
    // 2028-01-15.
    ("xvus-prim28-ca", "2028-03-10", true),
    ("xvus-prim28-tx", "2028-03-10", true),
    ("xvus-prim28-pa", "2028-04-28", true),
    ("xvus-twnpres-28", "2028-01-18", true),
    ("xvus-prim28", "2028-03-03", true),
    ("xvus-sen28-ohnom", "2028-03-24", true),
    ("xvus-sen28-panom", "2028-04-28", true),
    ("xvus-sen28-ianom", "2028-06-09", true),
    ("xvus-sen28-nynom", "2028-06-30", true),
    ("xvus-sen28-utnom", "2028-06-30", true),
    ("xvus-sen28-aznom", "2028-07-21", true),
    ("xvus-sen28-winom", "2028-08-11", true),
    // Dated three days past the primary, or past the runoff where the state has
    // one: North Carolina's second primary 05-16, Georgia 06-20, South Dakota 08-01.
    ("xvus-sen28-ncnom", "2028-05-19", true),
    ("xvus-sen28-ganom", "2028-06-23", true),
    ("xvus-sen28-sdnom", "2028-08-04", true),
    ("xvus-sen28-nvnom", "2028-06-16", true),
    ("xvus-sen28-nhnom", "2028-09-15", true),
    // Added 2027-01-01, three days past each primary; none of these states has
    // a runoff.
    ("xvus-sen28-innom", "2028-05-05", true),
    ("xvus-sen28-kynom", "2028-05-19", true),
    ("xvus-sen28-conom", "2028-06-30", true),
    ("xvus-sen28-ksnom", "2028-08-04", true),
    ("xvus-sen28-tnnom", "2028-08-06", true),
    ("xvus-sen28-ctnom", "2028-08-11", true),
    ("xvus-sen28-flnom", "2028-08-25", true),
    ("xvus-gov28-innom", "2028-05-05", true),
    ("xvus-gov28-ncnom", "2028-05-19", true),
    ("xvus-gov28-wvnom", "2028-05-12", true),
    ("xvus-gov28-mtnom", "2028-06-09", true),
    ("xvus-gov28-utnom", "2028-06-30", true),
    ("xvus-pres28-demnom", "2028-08-25", true),
    ("xvus-pres28-repnom", "2028-08-25", true),
    ("xvus-pres28-demvp", "2028-08-25", true),
    ("xvus-pres28-repvp", "2028-08-25", true),
    ("xvus-pres28-winner", "2029-01-21", true),
    ("xvus-pres28", "2028-11-10", true),
    ("xvus-control28", "2028-11-10", true),
    ("xvus-sen28", "2028-11-10", true),
    ("xvus-gov28", "2028-11-10", true),
    ("xvus-hr28", "2028-11-10", true),
    ("xvus-nextscotus", "2029-01-20", false),
    // November 3 midterms. Both venues settle on media calls (Kalshi at 4 of 8
    // designated sources, PM-US on tertiary-source consensus), so the hold is
    // days, not the January swearing-in Kalshi's expiry reads as. Dated three
    // days past the election for the slow counts; PM-US and Kalshi paid the
    // Brazil runoff within five hours of the polls closing.
    //
    // Vermont sends a race with no majority to the General Assembly, which
    // sits in January, and Kalshi's `KXVTGOVOUTRIGHT` prices that near 30%.
    // Both contracts follow that vote, so these two rows carry the expected
    // hold rather than the bound. They precede the `xvus-mid26` row because
    // the first prefix hit wins.
    ("xvus-mid26-gov-vt", "2026-11-24", true),
    ("xvus-mid26-ltgov-vt", "2026-11-24", true),
    ("xvus-mid26", "2026-11-06", true),
];

/// `-> (YYYY-MM-DD, estimated)`. `None` when the family is unknown, which
/// callers must treat as "no APR", never as zero.
///
/// A rolled pair (`crate::roll`) has no row in `RULES`: its id carries the day
/// it resolves. `RULES` is read first, so an id it already dates keeps that
/// date.
pub fn resolve_date(rel_id: &str) -> Option<(&'static str, bool)> {
    RULES
        .iter()
        .find(|(prefix, _, _)| rel_id.starts_with(prefix))
        .map(|(_, date, est)| (*date, *est))
        .or_else(|| crate::roll::instance(rel_id).map(|(_, day)| (interned(day), false)))
}

/// `YYYY-MM-DD` for `day` with the lifetime the table's dates have, so a date
/// read out of an id is the same type as one written in `RULES`. Each distinct
/// day is allocated once and kept.
/// True when `rel_id`'s date comes from the id itself and not from a row
/// above: a pair `arb-roll` added. Such a pair has no hand-written blackout
/// row either; its cutoff is the roller's (`roll::blackouts_path`).
pub fn is_rolled(rel_id: &str) -> bool {
    !RULES.iter().any(|(prefix, _, _)| rel_id.starts_with(prefix)) && crate::roll::instance(rel_id).is_some()
}

fn interned(day: i64) -> &'static str {
    static SEEN: std::sync::Mutex<std::collections::BTreeMap<i64, &'static str>> =
        std::sync::Mutex::new(std::collections::BTreeMap::new());
    let mut seen = SEEN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    seen.entry(day).or_insert_with(|| Box::leak(iso_from_day(day).into_boxed_str()))
}

/// Days since 1970-01-01 for a proleptic Gregorian date (Hinnant's
/// days_from_civil). Written out rather than pulling a date crate into a crate
/// whose whole point is having almost no dependencies.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Epoch day for a `YYYY-MM-DD` string.
pub fn parse_iso(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let y: i64 = s.get(0..4)?.parse().ok()?;
    let m: i64 = s.get(5..7)?.parse().ok()?;
    let d: i64 = s.get(8..10)?.parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    Some(days_from_civil(y, m, d))
}

/// `YYYY-MM-DD` for an epoch DAY (days since 1970-01-01). The inverse of
/// [`parse_iso`], and the piece that was missing: without it, three other files
/// wrote out `civil_from_days` again to turn a day number back into a string,
/// and a fourth re-derived the whole calendar (leap years included) to walk a
/// date range.
pub fn iso_from_day(day: i64) -> String {
    let (y, m, d) = civil_from_days(day);
    format!("{y:04}-{m:02}-{d:02}")
}

/// `YYYY-MM-DD` in UTC for an epoch-seconds instant.
pub fn today_iso(epoch_s: f64) -> String {
    iso_from_day((epoch_s / 86400.0).floor() as i64)
}

/// Years until the family's resolve date. Python floors the day count at 1
/// before dividing, so a same-day or already-past resolve yields a finite APR
/// rather than dividing by zero.
pub fn years_to(rel_id: &str, today_iso: &str) -> Option<f64> {
    let (rd, _) = resolve_date(rel_id)?;
    let days = parse_iso(rd)? - parse_iso(today_iso)?;
    Some(days.max(1) as f64 / 365.25)
}

/// The family's resolve date when `today_iso` is already past it. A pair still
/// open after its date is waiting on the venue to settle it, and [`years_to`]
/// floors the horizon at one day, so any edge there would read as a huge APR
/// and clear any bar. Callers refuse new entries on it; a pair that really is
/// still live needs a later date in `RULES`. On the date itself the pair is
/// not past: that is the day it is expected to settle.
pub fn past_resolve(rel_id: &str, today_iso: &str) -> Option<&'static str> {
    let (rd, _) = resolve_date(rel_id)?;
    (parse_iso(rd)? < parse_iso(today_iso)?).then_some(rd)
}

/// Years between two `YYYY-MM-DD` dates, floored at one day. For callers that
/// already know the resolve date (a ledger record can carry its own).
pub fn years_between(from_iso: &str, to_iso: &str) -> Option<f64> {
    let days = parse_iso(to_iso)? - parse_iso(from_iso)?;
    Some(days.max(1) as f64 / 365.25)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rules_match_python() {
        assert_eq!(resolve_date("xvus-nobel-peace-26-elonmusk"), Some(("2026-10-09", true)));
        assert_eq!(resolve_date("xvus-fedcut-26-usfed-2026-cut"), Some(("2026-12-31", false)));
        assert_eq!(resolve_date("xvus-unknown-family-99"), None);
    }

    /// The family quoting WITHOUT a hurdle until 2026-07-29, because a rel with
    /// no date here gets `years_to == None` and `set_apr` then leaves the
    /// hurdle off. The date is read off the relationship's own Kalshi legs.
    ///
    /// The absences are the load-bearing half, and they are absent for TWO
    /// different reasons:
    ///
    /// * `xv-*-nom-2028-*` settle at conventions whose dates are not
    ///   published, so any date would be invented.
    /// * `xvus-btc150k-ladder-*` DO carry their expiry in their own ids and
    ///   tickers (`KXBTCMAX150-25-26JUL31`), so the date is knowable — but they
    ///   are `cross-venue-equivalent` with a kalshi + polymarket_us pair, and
    ///   for those a date is also the ONLY thing that was keeping them out of
    ///   armed auto take-take (`Skip::NoResolveDate`). Dating them widens the
    ///   auto-execution set, which is a separate decision from a maker hurdle.
    ///   The 07-31 rung is the sharp end: two days from expiry a 1c edge
    ///   annualizes near 185%/yr, so the APR test cannot refuse anything on it.
    #[test]
    fn the_dated_families_that_were_quoting_unhurdled_now_resolve() {
        assert_eq!(
            resolve_date("kalshi-fed-dec26-t375-implies-t350"),
            Some(("2026-12-31", false)),
            "same December FOMC as xvus-fedcut-26"
        );
        for still_undated in ["xv-dem-nom-2028-newsom", "xv-rep-nom-2028-vance"] {
            assert_eq!(resolve_date(still_undated), None, "{still_undated}");
        }
    }

    /// The December rung was dated on 2026-07-31 and the other two were NOT,
    /// which makes the prefix's narrowness the whole safety property: dating
    /// this family widens the armed take-take set, and a prefix one character
    /// looser (`xvus-btc150k-ladder`) would have widened it by three pairs
    /// instead of one — including a rung resolving that same day, whose
    /// day-floored horizon reads any edge as a triple-digit APR and so clears
    /// every bar the engine has.
    #[test]
    fn only_the_december_btc150k_rung_is_dated() {
        assert_eq!(
            resolve_date("xvus-btc150k-ladder-12-31-2026"),
            Some(("2026-12-31", false)),
            "Kalshi's own stated bound, not an estimate"
        );
        for undated in ["xvus-btc150k-ladder-07-31-2026", "xvus-btc150k-ladder-08-31-2026"] {
            assert_eq!(resolve_date(undated), None, "{undated} must stay unhurdled AND out of take-take");
        }
    }

    /// The neighbouring BTC family must be unaffected in both directions: it
    /// keeps its own date, and it does not lend it to the ladder.
    #[test]
    fn the_two_btc_families_stay_separate() {
        assert_eq!(resolve_date("xvus-btcmax-26-31-2026-150k"), Some(("2026-12-31", false)));
        assert_eq!(resolve_date("xvus-btc150k-ladder-01-31-2027"), None, "an undated rung is undated");
    }

    /// The families that made up the undated `[other]` topic now price a hold,
    /// and the two expired btc150k rungs they sit beside stay undated.
    #[test]
    fn the_other_topic_families_resolve() {
        assert_eq!(resolve_date("xvus-heisman-26-archmanning"), Some(("2026-12-15", true)));
        assert_eq!(resolve_date("xvus-oscars-bestpic-27-theodyssey"), Some(("2027-03-16", true)));
        assert_eq!(resolve_date("xvus-tsla-q3-deliv-q3-above-480k"), Some(("2026-10-02", true)));
        assert_eq!(resolve_date("xvus-aliens-26-12-31-2026"), Some(("2027-01-01", false)));
        assert_eq!(resolve_date("xvus-bestai-26dec-anthropic"), Some(("2027-01-05", true)));
        assert_eq!(resolve_date("xvus-fedmtg-26oct-cut25"), Some(("2026-10-28", true)));
        assert_eq!(resolve_date("xvus-fedmtg-26dec-nochng"), Some(("2026-12-09", true)));
        assert_eq!(resolve_date("xvus-cpi-26sep-coremom-gt0p3"), Some(("2026-10-14", true)));
        assert_eq!(resolve_date("xvus-cpi-26sep-mom-gtn0p2"), Some(("2026-10-14", true)));
        assert_eq!(resolve_date("xvus-gdp-26q3-gt1p5"), Some(("2026-10-30", true)));
        assert_eq!(resolve_date("xvus-cpi-26oct-mom-gtn0p1"), Some(("2026-11-10", true)));
        assert_eq!(resolve_date("xvus-cpi-26oct-coremom-gt0p3"), Some(("2026-11-10", true)));
        assert_eq!(resolve_date("xvus-nfp-26oct-gt100k"), Some(("2026-11-06", true)));
        assert_eq!(resolve_date("xvus-btc150k-ladder-07-31-2026"), None);
    }

    /// A tradable family with no date here quotes with no hurdle at all.
    #[test]
    fn the_volume_families_resolve() {
        assert_eq!(resolve_date("xvus-u3-26oct-gt4p1"), Some(("2026-11-06", true)));
        assert_eq!(resolve_date("xvus-mlb-26-roy-nl-salstewart"), Some(("2026-11-09", true)));
        assert_eq!(resolve_date("xvus-mlb-26-mvp-al-yordanalvarez"), Some(("2026-11-12", true)));
        assert_eq!(resolve_date("xvus-nfl-27-mvp-joshallen"), Some(("2027-02-15", true)));
        assert_eq!(resolve_date("xvus-oscars-bestactor-27-mattdamon"), Some(("2027-03-16", true)));
        assert_eq!(resolve_date("xvus-oscars-bestactress-27-annehathaway"), Some(("2027-03-16", true)));
        assert_eq!(resolve_date("xvus-spotify-26-song-us-choosintexas"), Some(("2026-12-03", true)));
        assert_eq!(resolve_date("xvus-gta6-26-by-nov19"), Some(("2026-11-19", true)));
        assert_eq!(resolve_date("xvus-cryptoleg-26-12-31"), Some(("2027-01-01", false)));
        assert_eq!(resolve_date("xvus-gashi-26-gt4p6"), Some(("2027-01-01", false)));
    }

    /// Every family onboarded 2026-11-05 is dated, and the families it extends
    /// (TIME, Spotify, NFL, Oscars Best Picture) keep their existing rows.
    #[test]
    fn the_november_families_resolve() {
        for (id, date, est) in [
            ("xvus-btcye-26-b77500", "2027-01-01", false),
            ("xvus-btcye-26-above150k", "2027-01-01", false),
            ("xvus-gaslo-26-lt3p60", "2027-01-01", false),
            ("xvus-fedgt25-26-12-31", "2027-01-01", false),
            ("xvus-putzel-26-12-31", "2027-01-01", false),
            ("xvus-gas-26nov-on30-gt3p70", "2026-12-01", false),
            ("xvus-gas-26nov-max-gt4p25", "2026-12-01", false),
            ("xvus-gas-26nov-min-lt3p90", "2026-12-01", false),
            ("xvus-grammynom-27-aoty-lux", "2026-11-17", true),
            ("xvus-cma-26-eoty-ellalangley", "2026-11-19", true),
            ("xvus-oscarnom-27-bestpic-theodyssey", "2027-01-22", true),
            ("xvus-grammy-27-aoty-lux", "2027-02-08", true),
            ("xvus-cong120-hrmin-jimjordan", "2026-11-11", true),
            ("xvus-cong120-senmin-johnthune", "2026-11-11", true),
            ("xvus-cong120-senmaj-chuckschumer", "2026-12-10", true),
            ("xvus-cong120-speaker-hakeemjeffries", "2027-01-04", true),
            ("xvus-bbsong-26nov28-dracula", "2026-11-28", true),
            ("xvus-bbalbum-26-taylorswift", "2026-12-27", true),
            ("xvus-gsearch-26-donaldtrump", "2026-12-10", true),
            ("xvus-bestai-26nov-google", "2026-12-01", true),
            ("xvus-time-poty-26-xijinping", "2026-12-09", true),
            ("xvus-spotify-26-artist-us-badbunny", "2026-12-03", true),
            ("xvus-nfl-27-opoy-joshallen", "2027-02-15", true),
            ("xvus-oscars-bestpic-27-youcanseeeverything", "2027-03-16", true),
        ] {
            assert_eq!(resolve_date(id), Some((date, est)), "{id}");
        }
        // The new rows sit beside older families sharing a stem and must not
        // capture them: the first prefix hit wins.
        assert_eq!(resolve_date("xvus-gashi-26-gt4p6"), Some(("2027-01-01", false)));
        assert_eq!(resolve_date("xvus-bestai-26dec-anthropic"), Some(("2027-01-05", true)));
        assert_eq!(resolve_date("xvus-oscars-bestactor-27-mattdamon"), Some(("2027-03-16", true)));
    }

    #[test]
    fn the_families_added_on_11_29_resolve() {
        assert_eq!(resolve_date("xvus-cca-27-bestpic-theodyssey"), Some(("2027-01-04", true)));
        assert_eq!(resolve_date("xvus-gdp-26q4-gt3p5"), Some(("2027-01-28", true)));
    }

    /// The families added 2026-12-12, and the prefixes that must not shadow
    /// each other: a nominee row sits above the general-election row it shares a
    /// prefix with, and the All-Star and MVP rows above the rest of the NBA.
    #[test]
    fn the_families_added_on_12_12_resolve() {
        for (id, date) in [
            ("xvus-cpi-26dec-coreyoy-gt2p9", "2027-01-13"),
            ("xvus-fedmtg-27mar-cut25", "2027-03-17"),
            ("xvus-oscars-27-bestdir-christophernolan", "2027-03-16"),
            ("xvus-nba-27-allstar-stephencurry", "2027-02-21"),
            ("xvus-nba-27-mvp-nikolajokic", "2027-05-17"),
            ("xvus-nba-27-roy-ajdybantsa", "2027-06-18"),
            ("xvus-gov27-msnomr-tatereeves", "2027-09-03"),
            ("xvus-gov27-ms-r", "2027-11-05"),
            ("xvus-gov27-la-r", "2027-11-23"),
            ("xvus-houstonmayor-27-johnwhitmire", "2027-12-14"),
            ("xvus-sen28-ohnomr-jimjordan", "2028-03-24"),
            ("xvus-sen28-oh-d", "2028-11-10"),
            ("xvus-sen28-aznomr-karilake", "2028-07-21"),
            ("xvus-pres28-demnom-gavinnewsom", "2028-08-25"),
            ("xvus-pres28-winner-jdvance", "2029-01-21"),
            ("xvus-pres28-party-d", "2028-11-10"),
            ("xvus-pres28-st-wi-d", "2028-11-10"),
        ] {
            assert_eq!(resolve_date(id), Some((date, true)), "{id}");
        }
        // The 2026 rows beside them are unchanged.
        assert_eq!(resolve_date("xvus-time-poty-26-lionelmessi"), Some(("2026-12-09", true)));
        assert_eq!(resolve_date("xvus-fedmtg-26dec-nochng"), Some(("2026-12-09", true)));
    }

    /// Every row added 2027-01-01 dates an id of its own family, and the rows
    /// that share a prefix with an older one sit ahead of it.
    #[test]
    fn the_2027_01_01_rows_date_their_families_and_no_one_elses() {
        for (id, date) in [
            ("xvus-cb-boi-27jan-nochng", "2027-01-04"),
            ("xvus-ism-mfg-26dec-ge54", "2027-01-05"),
            ("xvus-krunemp-26dec-gt2p6", "2027-01-12"),
            ("xvus-fomcdissent-27jan-eq3", "2027-01-27"),
            ("xvus-cb-cbr-27feb-nochng", "2027-02-12"),
            ("xvus-fedfunds-27dec-ge4p25", "2028-01-01"),
            ("xvus-spcx-26q4-npc-gt295gw", "2027-02-18"),
            ("xvus-ant-fy27-rev-gt180b", "2028-02-25"),
            ("xvus-steam-26-hof-eldenring", "2027-01-03"),
            ("xvus-baftanom-27-film-theodyssey", "2027-01-20"),
            ("xvus-bafta-27-film-theodyssey", "2027-02-22"),
            ("xvus-whr-27-first-finland", "2027-03-21"),
            ("xvus-nyt100-27-top10-viacarota", "2027-06-30"),
            ("xvus-spotify-27-artist2-taylorswift", "2027-12-03"),
            ("xvus-ngapres-27-atikuabubakar", "2027-02-09"),
            ("xvus-mngpres-27-gombojavynzandanshatar", "2027-03-14"),
            ("xvus-anchoragemayor-27-suzannelafrance", "2027-05-21"),
            ("xvus-cospringsmayor-27-yemimobolade", "2027-05-21"),
            ("xvus-slcmayor-27-rossromero", "2027-11-19"),
            ("xvus-orlandomayor-27-annaeskamani", "2027-12-10"),
            ("xvus-twnpres-28-kmt", "2028-01-18"),
            ("xvus-hr28-az03-d", "2028-11-10"),
            // A longer prefix ahead of the row it shares a stem with: the
            // special general election and its primary, three states and the
            // early ones, each nominee contest and its general election.
            ("xvus-sen27-mn-d", "2027-11-05"),
            ("xvus-sen27-mnnomd-alfranken", "2027-08-13"),
            ("xvus-prim28-ca-rep-jdvance", "2028-03-10"),
            ("xvus-prim28-tx-rep-tedcruz", "2028-03-10"),
            ("xvus-prim28-pa-dem-joshshapiro", "2028-04-28"),
            ("xvus-prim28-nh-rep-jdvance", "2028-03-03"),
            ("xvus-sen28-innomr-toddyoung", "2028-05-05"),
            ("xvus-sen28-kynomr-danielcameron", "2028-05-19"),
            ("xvus-sen28-conomd-michaelbennet", "2028-06-30"),
            ("xvus-sen28-ksnomr-vickischmidt", "2028-08-04"),
            ("xvus-sen28-tnnomr-timburchett", "2028-08-06"),
            ("xvus-sen28-ctnomd-richardblumenthal", "2028-08-11"),
            ("xvus-sen28-flnomd-angienixon", "2028-08-25"),
            ("xvus-sen28-ky-d", "2028-11-10"),
            ("xvus-sen28-tn-r", "2028-11-10"),
            ("xvus-gov28-innomr-toddrokita", "2028-05-05"),
            // Older rows keep their own ids, and cover the new names in theirs.
            ("xvus-ant-27feb-rev-gt22p0b", "2027-02-26"),
            ("xvus-fedmtg-27jan-hike25", "2027-01-27"),
            ("xvus-oscars-27-bestsong-runway", "2027-03-16"),
            ("xvus-globes-27-song-lanieve", "2027-01-11"),
            ("xvus-nfldraft-27-top5-archmanning", "2027-04-30"),
            ("xvus-sen28-utnomr-mikelee", "2028-06-30"),
        ] {
            assert_eq!(resolve_date(id).map(|(d, _)| d), Some(date), "{id}");
        }
    }

    /// A rolled pair's id is its own row, and a row in `RULES` still wins.
    #[test]
    fn a_rolled_pair_resolves_on_the_day_in_its_id() {
        assert_eq!(resolve_date("xvus-gasw-26dec28-gt3p34"), Some(("2026-12-28", false)));
        assert_eq!(resolve_date("xvus-rt-27jan04-pendul-ge46"), Some(("2027-01-04", false)));
        assert_eq!(resolve_date("xvus-hormuz-27jan05-wk-ge14"), Some(("2027-01-05", false)));
        // The same day twice is the same string.
        let (a, _) = resolve_date("xvus-nflx-26dec29-movus-badday").unwrap();
        let (b, _) = resolve_date("xvus-bbw-26dec29-song-lastchristmas").unwrap();
        assert!(std::ptr::eq(a, b));
        // 2026-12-19's hand-written instances name the week, not the day it
        // resolves, and their rows say which day that is.
        assert_eq!(resolve_date("xvus-hormuz-26dec27-pk-ge9"), Some(("2026-12-29", false)));
        assert_eq!(resolve_date("xvus-bbw-27jan02-song-lastchristmas"), Some(("2026-12-29", true)));
        // Not a date, or not a rolled stem: still undated.
        assert_eq!(resolve_date("xvus-gasw-26dec32-gt3p34"), None);
        assert!(is_rolled("xvus-gasw-26dec28-gt3p34"));
        assert!(!is_rolled("xvus-hormuz-26dec27-pk-ge9"), "a hand-added instance has its own row");
        assert!(!is_rolled("xvus-gasw-26dec32-gt3p34") && !is_rolled("xvus-gas-26dec-on31-gt3p20"));
        assert_eq!(resolve_date("xvus-gasx-26dec28-gt3p34"), None);
        assert_eq!(past_resolve("xvus-gasw-26dec28-gt3p34", "2026-12-28"), None);
        assert_eq!(past_resolve("xvus-gasw-26dec28-gt3p34", "2026-12-29"), Some("2026-12-28"));
        assert_eq!(years_to("xvus-gasw-26dec28-gt3p34", "2026-12-21"), Some(7.0 / 365.25));
    }

    /// The families onboarded 2026-12-19. A nominee row sits ahead of the
    /// general-election prefix it shares, and each weekly print has its own day.
    #[test]
    fn the_families_added_on_12_19_resolve() {
        for (id, date, estimated) in [
            ("xvus-fedmtg-27jun-cut25", "2027-06-09", true),
            ("xvus-cb-boj-27jan-nochng", "2027-01-22", true),
            ("xvus-cb-boc-27jan-hike25", "2027-01-27", true),
            ("xvus-cb-bcb-27jan-hike25", "2027-01-27", true),
            ("xvus-cb-boe-27feb-cut25", "2027-02-04", true),
            ("xvus-cb-banxico-27feb-cut25", "2027-02-11", true),
            ("xvus-nvda-27feb-guide-gt147p5b", "2027-02-25", true),
            ("xvus-nvda-27feb-dcrev-gt121b", "2027-02-25", true),
            ("xvus-ant-27feb-rev-gt22p0b", "2027-02-26", true),
            ("xvus-dsl-26dec-on31-gt5p00", "2027-01-01", false),
            ("xvus-bestai-wk26dec21-anthropic", "2026-12-21", false),
            ("xvus-nflx-26dec22-movus-drseussthegrinch", "2026-12-22", false),
            ("xvus-hormuz-26dec20-wk-ge16", "2026-12-22", false),
            ("xvus-hormuz-26dec27-pk-ge9", "2026-12-29", false),
            ("xvus-bbw-27jan02-song-alliwantforchristmasisyou", "2026-12-29", true),
            ("xvus-rt-avedoo-26dec21-ge40", "2026-12-21", false),
            ("xvus-rt-dune3-26dec21-ge78", "2026-12-21", false),
            ("xvus-rt-werwul-26dec28-ge73", "2026-12-28", false),
            ("xvus-rt-artifi-27jan11-ge87", "2027-01-11", false),
            ("xvus-nfldraft-27-pick1-jeremiahsmith", "2027-04-30", true),
            ("xvus-gov27-kynomr-jamescomer", "2027-05-21", true),
            ("xvus-govcombo-27-dms-dla-rky", "2027-11-23", true),
            ("xvus-sen28-ncnomd-wileynickel", "2028-05-19", true),
            ("xvus-sen28-ganomr-briankemp", "2028-06-23", true),
            ("xvus-sen28-sdnomr-martyjackley", "2028-08-04", true),
            ("xvus-sen28-nvnomr-adamlaxalt", "2028-06-16", true),
            ("xvus-sen28-nhnomr-chrissununu", "2028-09-15", true),
            ("xvus-gov28-ncnomr-markwalker", "2028-05-19", true),
            ("xvus-gov28-wvnomr-jimjustice", "2028-05-12", true),
            ("xvus-gov28-mtnomr-austinknudsen", "2028-06-09", true),
            ("xvus-gov28-utnomr-blakemoore", "2028-06-30", true),
            ("xvus-prim28-nh-rep-thomasmassie", "2028-03-03", true),
            ("xvus-sen28-la-r", "2028-11-10", true),
        ] {
            assert_eq!(resolve_date(id), Some((date, estimated)), "{id}");
        }
        // The rows they sit beside are unchanged.
        assert_eq!(resolve_date("xvus-bestai-26dec-anthropic"), Some(("2027-01-05", true)));
        assert_eq!(resolve_date("xvus-gov27-ky-r"), Some(("2027-11-05", true)));
        assert_eq!(resolve_date("xvus-nfl-27-mvp-joshallen"), Some(("2027-02-15", true)));
    }

    /// Every family onboarded 2026-11-20 is dated, and the families it extends
    /// (Spotify, Google Year in Search, TIME) keep their existing rows.
    #[test]
    fn the_late_november_families_resolve() {
        for (id, date) in [
            ("xvus-cpi-26nov-yoy-gt3p6", "2026-12-10"),
            ("xvus-cpi-26nov-coremom-gt0p2", "2026-12-10"),
            ("xvus-nfp-26nov-gt50k", "2026-12-04"),
            ("xvus-u3-26nov-gt4p0", "2026-12-04"),
            ("xvus-tga-26-goty-gtavi", "2026-12-11"),
            ("xvus-globesnom-27-picmc-wildhorsenine", "2026-12-08"),
            ("xvus-globes-27-picdra-labolanegra", "2027-01-11"),
            ("xvus-taipei-26-chiangwanan", "2026-12-01"),
            ("xvus-lahouse-26-la06-r", "2026-12-15"),
            ("xvus-chimayor-27-alexigiannoulias", "2027-04-09"),
            ("xvus-spotify-26-album2-global-arirang", "2026-12-03"),
            ("xvus-gsearch-26-movie-obsession", "2026-12-10"),
            ("xvus-time-poty-26-lionelmessi", "2026-12-09"),
        ] {
            assert_eq!(resolve_date(id), Some((date, true)), "{id}");
        }
        // The October releases keep their own dates beside the November rows.
        assert_eq!(resolve_date("xvus-cpi-26oct-mom-gt0p3"), Some(("2026-11-10", true)));
        assert_eq!(resolve_date("xvus-u3-26oct-gt3p9"), Some(("2026-11-06", true)));
    }

    /// Vermont's statewide rows must win over the general midterm row, and the
    /// rest of the midterm family, Vermont's House seat included, must not
    /// pick up their later date.
    #[test]
    fn vermont_statewide_races_carry_the_general_assembly_hold() {
        assert_eq!(resolve_date("xvus-mid26-gov-vt-r"), Some(("2026-11-24", true)));
        assert_eq!(resolve_date("xvus-mid26-ltgov-vt-mollygray"), Some(("2026-11-24", true)));
        assert_eq!(resolve_date("xvus-mid26-house-vt-al-d"), Some(("2026-11-06", true)));
        assert_eq!(resolve_date("xvus-mid26-sen-tx-d"), Some(("2026-11-06", true)));
        assert_eq!(resolve_date("xvus-mid26-control-senate-d"), Some(("2026-11-06", true)));
        assert_eq!(resolve_date("xvus-mid26-ref-ca-wealthtax"), Some(("2026-11-06", true)));
    }

    #[test]
    fn civil_days_are_exact() {
        assert_eq!(parse_iso("1970-01-01"), Some(0));
        assert_eq!(parse_iso("2026-07-28").unwrap() - parse_iso("2026-07-27").unwrap(), 1);
        assert_eq!(parse_iso("2028-03-01").unwrap() - parse_iso("2028-02-28").unwrap(), 2);
        assert_eq!(parse_iso("garbage"), None);
    }

    #[test]
    fn today_iso_round_trips() {
        let d = parse_iso("2026-07-28").unwrap() as f64 * 86400.0;
        assert_eq!(today_iso(d), "2026-07-28");
        assert_eq!(today_iso(d + 86399.0), "2026-07-28");
        assert_eq!(today_iso(d + 86400.0), "2026-07-29");
        assert_eq!(today_iso(0.0), "1970-01-01");
    }

    /// The property the three deleted re-implementations were each relied on
    /// for: `parse_iso` and `iso_from_day` are inverses over every day the
    /// dashboard can be asked to render, leap days and century rules included.
    #[test]
    fn epoch_days_and_iso_strings_are_inverses() {
        for day in [0, 1, -1, 20_657, 21_915, 25_567] {
            assert_eq!(parse_iso(&iso_from_day(day)), Some(day));
        }
        assert_eq!(iso_from_day(0), "1970-01-01");
        assert_eq!(iso_from_day(20_657), "2026-07-23");
        // 2028 is a leap year, 2100 is not.
        assert_eq!(iso_from_day(parse_iso("2028-02-28").unwrap() + 1), "2028-02-29");
        assert_eq!(iso_from_day(parse_iso("2100-02-28").unwrap() + 1), "2100-03-01");
    }

    #[test]
    fn a_pair_is_past_its_resolve_date_from_the_day_after() {
        let id = "xvus-nobel-peace-26-elonmusk";
        assert_eq!(past_resolve(id, "2026-10-08"), None);
        assert_eq!(past_resolve(id, "2026-10-09"), None, "the date itself is the settle day");
        assert_eq!(past_resolve(id, "2026-10-10"), Some("2026-10-09"));
        assert_eq!(past_resolve("xvus-unknown-family-99", "2099-01-01"), None, "no date, nothing to pass");
        assert_eq!(past_resolve(id, "not a date"), None);
    }

    #[test]
    fn years_floor_at_one_day() {
        let y = years_to("xvus-nobel-peace-26-elonmusk", "2026-10-09").unwrap();
        assert!((y - 1.0 / 365.25).abs() < 1e-9, "same-day resolves floor to 1 day, got {y}");
        assert!(years_to("xvus-nobel-peace-26-elonmusk", "2027-01-01").unwrap() > 0.0);
        assert!(years_between("2026-07-28", "2027-07-28").unwrap() - 1.0 < 0.01);
    }
}
