# vectordb
<img src="docs/img/badges.svg">

Document store with kNN search, metadata filters and LRU eviction over any storage.Conn backend

## Storage that the browser keeps

`vectordb` never asks the browser to keep its storage: that is the app's call, from a user gesture,
with `device.Persist()` (`webtyp.com/device`), so an eviction is never silent and never asked for twice.
