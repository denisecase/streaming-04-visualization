# Project Instructions

Use with the [EPIC Workflows](https://professional-analytics.github.io/epic/).

## Topic

Streaming visualization using Kafka, validation, enrichment, and live charts.

This project focuses on visualizing streaming messages as they are consumed.

The example project:

- produces sales messages to a Kafka topic
- consumes messages from Kafka
- validates each message against a data contract
- enriches valid messages with derived fields
- updates a live chart as messages arrive
- writes consumed records to a local CSV file

## Example Files

Review these files before making your changes:

| File | Purpose |
| --- | --- |
| `src/streaming/kafka_producer.py` | Produces sales messages to Kafka |
| `src/streaming/kafka_consumer.py` | Consumes, validates, enriches, and charts messages |
| `src/streaming/data_validation/data_contract.py` | Defines the data contract |
| `src/streaming/data_engineering/derived_fields.py` | Computes derived fields |
| `src/streaming/visualizations/live_visualizations.py` | Updates the live chart |

The example data starts in:

```text
data/sales.csv
```

Run commands are in `README.md`.

## Explore the Example Project

Read the project and run it before making any changes.
Look at the terminal output, the files in **data/output/**, and **project.log**.
These results are your baseline for comparison.

## Perform a First Technical Modification

Copy the consumer file:

```text
src/streaming/kafka_consumer.py
```

Rename your copy:

```text
src/streaming/kafka_consumer_yourname.py
```

Use your name or any professional alias, in lowercase with underscores.
For full credit, include it in the name of each code file you create.

Run your copied file and make one small change.

Good options include:

- change the **KAFKA_TOPIC** name in `.env`
- change the **PRODUCER_MESSAGE_COUNT** in `.env`
- change the **PRODUCER_MESSAGE_INTERVAL_SECONDS** in `.env`
- change the live chart to use a different field
- change the chart title or axis labels
- write an additional output CSV field
- change what gets logged for each consumed message

Keep your change small enough that you can explain it clearly.

## Optional: Modify the Producer

You can leave the producer unchanged.

To customize the producer:

1. Copy `src/streaming/kafka_producer.py`.
2. Rename it `src/streaming/kafka_producer_yourname.py`.
3. Change the message source or message fields.
4. Run the full pipeline again.

## Implement a Custom Project (Using These Techniques)

Apply the same streaming visualization pattern to your own scenario.

You may:

- extend the current sales example
- change the live chart to use a different field
- create a different live chart
- add a second chart
- use a different dataset
- compare visual patterns across message groups

Document your work in `docs/index.md`.

Explain:

- what scenario or dataset you chose
- what changed from the example
- what your consumer does to each message
- what your chart shows
- what patterns or insights you observed in the stream

![Example Chart after 3 messages](./images/chart_after_3_messages.png)

## Communicate Results Professionally

Remove example instructions that no longer apply,
so the README, docs/, and src/ present **your work**.

Run your finished project and commit **project.log**
as evidence that it ran successfully.
