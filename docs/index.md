---
layout: home
title: "csvql: SQL on CSV files, where they sit"
description: "csvql runs SQL SELECT on CSV files where they sit. One binary: no import, no server, no database. Read-only, no network code, flat memory on aggregates, and an MCP server for agents."
---

<section id="what">
  <div class="wrap">
    <h2>What it <span class="accent">is</span></h2>
<pre>$ csvql <span class="k">"SELECT cab_type, COUNT(*) FROM 'trips.csv' GROUP BY cab_type"</span>
cab_type,COUNT(*)
green,32447
yellow,967553</pre>
    <div class="grid">
      <div class="card"><h3>Read-only, no network</h3><p>The SQL has no INSERT, UPDATE, DELETE or DROP, and the binary has no network code.</p></div>
      <div class="card"><h3>Flat memory on aggregates</h3><p>A <code>GROUP BY</code> over a 0.7&nbsp;GB file takes 0.2&nbsp;s and 74&nbsp;MB; over an 8&nbsp;GB file, 2.4&nbsp;s and the same 74&nbsp;MB. <code>ORDER BY</code> has to keep rows, so it does not stay flat.</p></div>
      <div class="card"><h3>An MCP server for agents</h3><p><code>csvql --mcp</code> gives an agent the same queries, confined to one folder, with results capped at about 100 rows per call.</p></div>
    </div>
  </div>
</section>

<section id="not">
  <div class="wrap">
    <h2>What it is <span class="accent">not</span></h2>
    <div class="grid">
      <div class="card"><h3>Not a database</h3><p>No UNION, no window functions, inner and left joins only, and the only subquery is <code>col IN (SELECT ...)</code>. Unsupported SQL errors rather than returning wrong data. If you need full SQL, use DuckDB.</p></div>
      <div class="card"><h3>Not for every file</h3><p>Input is CSV, TSV or the first sheet of an <code>.xlsx</code>. No Parquet and no JSON input.</p></div>
      <div class="card"><h3>Not fast everywhere</h3><p>Quoted CSV is about 3&times; slower than unquoted, and <code>MEDIAN</code> and <code>GROUP BY</code> with millions of groups are slower than DuckDB.</p></div>
    </div>
    <p>Every limitation, with its tracking issue: <a href="https://github.com/melihbirim/csvql/blob/main/SQL_REFERENCE.md#known-limitations">known limitations</a>.</p>
  </div>
</section>

<section id="install">
  <div class="wrap">
    <h2>Install</h2>
<pre><span class="c"># The binary (macOS / Linux)</span>
brew install melihbirim/csvql/csvql

<span class="c"># The libraries</span>
pip install csvql-query
npm install csvql-query

<span class="c"># Register the MCP server in Claude Code and Claude Desktop</span>
csvql install</pre>
    <p>Prebuilt binaries for macOS, Linux and Windows, and one-click <code>.mcpb</code> bundles for Claude Desktop, are on the <a href="https://github.com/melihbirim/csvql/releases">releases page</a>.</p>
  </div>
</section>

<section id="docs">
  <div class="wrap">
    <h2>Documentation</h2>
    <div class="scroll">
    <table>
      <tr><th>Document</th><th>What is in it</th></tr>
      <tr><td><a href="https://github.com/melihbirim/csvql/blob/main/docs/INSTALL.md">Install</a></td><td>Binaries, libraries, building from source, shell completions</td></tr>
      <tr><td><a href="https://github.com/melihbirim/csvql/blob/main/docs/MCP.md">MCP</a></td><td>MCP setup, tools, sandbox, remote access</td></tr>
      <tr><td><a href="https://github.com/melihbirim/csvql/blob/main/SQL_REFERENCE.md">SQL reference</a></td><td>Full SQL syntax, runnable examples, DuckDB differences, limitations</td></tr>
      <tr><td><a href="https://github.com/melihbirim/csvql/blob/main/SECURITY.md">Security</a></td><td>Security posture, network and disk-write guarantees, hardening</td></tr>
      <tr><td><a href="https://github.com/melihbirim/csvql/blob/main/CORRECTNESS.md">Correctness</a></td><td>What is tested against DuckDB, how, known gaps, error behaviour</td></tr>
      <tr><td><a href="https://github.com/melihbirim/csvql/blob/main/BENCHMARKS.md">Benchmarks</a></td><td>Full performance analysis vs DuckDB, polars, pandas, DataFusion</td></tr>
    </table>
    </div>
  </div>
</section>
