# Same eight queries, three platforms

> **Outline only.** No cloud platform has been measured yet. Fill in each section from `results/summary.md` after the final runs, and delete the notes in italics. Do not type a number that is not in that file.

## Question and answer

*Three sentences: what was asked, what tuning changed, and by how much, with the interval.*

## Setup

100 million orders over two years, with the busiest 1% of customers placing about 21.5% of them. Eight queries, one warm-up and seven measured runs each, in random order, with the result cache off. Every answer was checked against DuckDB.

*Add the dates, regions, editions and compute sizes from the line under each table. Say that the compute sizes are not equal.*

## Results

*One chart from `results/charts/` and the metered cost table. Use held cost, and say why, if metering was empty.*

## Three plans that changed

*For each: the query, files read before and after, and the reason in plain words.*

## What did not work

*Include search optimization on Snowflake if it was tested, and every "no measurable change".*

## When I would choose each platform

*Based on this evidence only, with its limits: one user, one size, one month.*

*Word findings narrowly: "On this data, at this size, in [month], clustering cut the median runtime of A3 on platform X from a to b."*
