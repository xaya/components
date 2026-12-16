# Xaya Components

This directory contains generic, reusable components for Xaya game state
processors (GSPs).  They are intended to be independent of any particular
game and depend only on [`libxayagame`](https://github.com/xaya/libxayagame)
and other basic libraries.

## Archival

The archival component maintains a MariaDB database of historical game data
alongside the GSP's main state, which is *append-only*, such as recording
events chronologically.  MySQL servers are not supported, as rows are written
with batch parameter binding.  Game logic can record entities and events
while processing blocks, and the archival data is updated and rolled back
together with the chain.  Application-specific tables and schema setup are
provided by a game-specific `xaya::Archival` subclass.
