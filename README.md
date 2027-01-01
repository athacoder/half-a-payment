# Half a Payment

A payment changes three tables. When a live database is copied into a lakehouse, each table is saved on its own. How
often does a reader see a state the database was never in, and what does it cost to stop that?

## What the real connector does

Postgres 16, Debezium 3.8.0, Kafka 4.4.0 and the Apache Iceberg sink connector 1.12.0 on one laptop. Every payment touches
all three tables. The connector was told to save about every two seconds. After each save, all rows were read and compared.

| Payments a second | Copying tasks | Saves that split a payment | Saves | Stand-in reader |
|---|---|---|---|---|
| 10 | one | 1% | 72 | 0 to 1% |
| 10 | three | 71% | 59 | 11 to 26% |
| 100 | one | 98% | 48 | 93 to 96% |
| 100 | three | 97% | 30 | 94 to 97% |

- **Burst size matters.** Debezium releases changes about every half second. A small burst arrives whole. A large one arrives
  in pieces, and the connector looks for a save request right after the first piece.
- **More tasks make it worse.** Each task checks for the request on its own, without waiting. In the slow three-task run most
  splits were 3 to 7 payments wide, about one burst. This is the likely cause, worked out after seeing the number.
- **Three tasks are not three by default.** With `tasks.max=3` and default settings, one task got all three tables. The rows
  above use a round-robin setting. Two more runs with the default gave 2% and 95%, like one task.
- **The stand-in reader** takes the same messages and could save after any batch. Its range covers three runs of its own and three
  beside the real connector, where it came out higher. It matches one task and is far too low for
  three slow ones, because it assumes all tasks notice a request together.
- **Checked by a change:** larger Kafka batches (900 KB, 50 ms wait) were predicted to help one task more than three. In the
  stand-in, splits at 100 a second fell to 1 to 3% and 15 to 18%. Not repeated with the real connector.

### How much money is out of step
Wallets and merchants should always add up. After each save, the money that had left a wallet but reached no merchant, in rupees
(`results/money.json`). Payments were 1 to 500 rupees, 250 on average.

| Payments a second | Copying tasks | Saves out of step | Average over all saves | Largest |
|---|---|---|---|---|
| 10 | one | 1 of 72 | 5 | 340 |
| 10 | three | 27 of 59 | 583 | 2,317 |
| 100 | one | 5 of 48 | 554 | 6,630 |
| 100 | three | 4 of 30 | 432 | 6,755 |

**Adding up balances misses most bad saves.** At 100 a second with one task, 47 of 48 saves split a payment, but only 5 were out of
step. In the other 42 both balances had changed and only the payment row was missing.

### When things go wrong

| What happened halfway | Newest read wrong | Careful read wrong | What else |
|---|---|---|---|
| The copying program was killed | 92% of 13 saves | 0% | No saves for 2 min 20 s. No payment lost. 2,845 payments stored twice in every table |
| One transaction of 4,000 payments | 59% of 29 | 0% | One save held 3,898 of the 4,000 |
| Payments that touch one, two or three tables | 79% of 24 | 0% | |
| A new column, default settings | 4% of 24 | 0% | **The new column was dropped from every row, with no ERROR line in the log** |
| A new column, `evolve-schema-enabled` | 4% of 24 | 0% | It arrived on every row after the change |

- **The repeats come from Debezium**, which sends again what it had not yet marked as sent. The first careful reader counted them
  twice. It now counts each log position once. A plain sum over the table would still be wrong.
- One run of each. The first crash run was stopped too early to judge and was repeated with a longer wait.

**Limits.** Nine of the 11 runs were stopped before the last changes were saved (up to 613 rows, all newer than the last save). One laptop, made-up payments, one run per row, a save every two seconds where real setups wait minutes. Saves within a run are not independent.

## What a reader can do about it

| Reader | Wrong at 10 a second | Wrong at 100 a second |
|---|---|---|
| Newest rows of each table | 1 to 71% | 95 to 98% |
| Up to the newest row position all tables share | 83 to 100% | 8 to 23% |
| **Up to, not including, the newest transaction all tables have reached** | **0%** | **0%** |

Over all 11 runs that last reader was right in 418 of 418 saves.

- **Count each log position once**, or a crash will double some payments.
- **Stop at a transaction, not at a row.** The rows of one payment have different log positions, so a row position can cut it again.
- **What it costs:** the reader must pick the last row per key. For 3 million changes a total took 0.21 s, against 0.02 s
  on a finished table (middle of five). It also needs the full history. A table that never changes would hold everyone back.
- **Reading all tables as of the same past minute does not help.** In simulation it was as wrong as reading the newest.

## The simulation that came first
It was run before the real connector, to decide if the project was worth doing. The setting fixed in advance was 10 payments a second and a
save every five minutes. The rule was to stop if under 0.1% of reads were wrong. One shared timer gave 46% (39 to 54% over five
made-up databases), separate timers 100%, and a writer that cuts every table at the same payment 0.6%. Stopping at the newest position
every table has reached gave 0 in all 432 settings, so the special writer was dropped.

**Do not quote the 46%.** It rests on a guessed 50 ms delay between tables, and the real pipeline did not work like that.

## Run it
```
pip install -r requirements.txt   # Python 3.11 or newer, then set PYTHONPATH=src
python -m halfpay        # every setting, about 15 seconds
python -m halfpay.cost   # reader cost on Iceberg tables
python -m pytest

sh pipeline/all.sh                          # stand-in reader only
sh pipeline/sink-run.sh 100 120 c100_one    # real connector and stand-in, then copies the tables out
python -m halfpay.real data/*.csv
python -m halfpay.saved data/lake/c100_one
python -m halfpay.money data/lake/c10_one data/lake/c10_spread data/lake/c100_one data/lake/c100_spread
python -m halfpay.page data/lake/c100_one   # site/data.js, then open site/index.html
```
The commands that start with `sh`, and those below them, need Docker and files that are not in this folder:

- `data/sink/`: the jar files of the Iceberg 1.12.0 Kafka Connect sink.
- `data/build/Cuts.class`: `pipeline/Cuts.java`, compiled against the `kafka-clients` jar.
- `data/sink/kafka-shim.jar`: the class in `pipeline/shim`, compiled the same way and packed as a jar.

These steps were done by hand and have not been repeated on another computer.

**The connector does not start on Kafka 4.4 as released.** It is built for Kafka 3.9 and calls `AppInfoParser`, which 4.4 moved. `pipeline/shim` puts a small class back.

The main test writes real Iceberg tables, reads only their rows, and must reach the same verdict as the simulation on every read.
