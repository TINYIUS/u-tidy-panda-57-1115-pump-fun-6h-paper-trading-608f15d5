# Pump.fun 6H Paper Trading Sprint Bot

[![bounty](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5.svg)](https://make.fun/c/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![rank](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/TINYIUS/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/rank.svg)](https://make.fun/c/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![reward](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/TINYIUS/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/reward.svg)](https://make.fun/c/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)

A deterministic momentum scalper for the make.fun pump.fun replay template
(`agent-fun/replay/v2`): the harness streams `hello`, then `batch` lines of
chain events, marks, fills and account state on stdin, and the bot answers
each batch with one `reply` line of orders echoing the batch `seq`.

## Strategy

- **Entries.** Young bonding-curve coins (15s–25min old) with real SOL
  behind them (3–65 SOL real reserve) and broad, buy-heavy flow: at least
  6 distinct buyers and 1.2 SOL of buys in the last minute, buys at least
  1.8x sells, no single buyer over 45% of buy volume, creator not dumping,
  price rising over 45s, not rolling over in the last 15s, and not already
  up more than 3.2x since first seen. Candidates are ranked by flow
  breadth, pressure, buy/sell ratio and momentum; at most 2 buys per batch.
- **Sizing.** 0.25 SOL tickets, capped at 0.85% of the coin's real reserve
  to stay under the 1% order cap, at most 5 open positions, at most 2
  entries per mint with a 10-minute cooldown after an exit.
- **Exits.** Hard stop at -16%, sell half at +55%, sell all at +160%, a
  trailing stop that arms at +35% and fires on a 26% giveback from peak,
  time exits at 12 minutes (unless comfortably green) and 25 minutes
  regardless, and a full flatten in the last 4 minutes of the window.
  Sells are chunked so proceeds stay under the reserve cap.
- **Guardrails.** Entry filters loosen late in the window if the bot is
  short of the 20 distinct round trips required, and a drawdown brake
  halves ticket size at 25% drawdown and stops new entries at 42%, keeping
  clear of the 50% max-drawdown limit.

## Determinism

No wall clock and no randomness: time comes from event timestamps and
slots, ties break on mint address, and malformed input degrades to an empty
reply. The two graded executions therefore produce identical action logs.

## Run

`main.ts` at the repository root, Node 22.18+ (TypeScript runs as-is):

```
node main.ts
```

It reads newline-delimited JSON on stdin and writes replies on stdout.
