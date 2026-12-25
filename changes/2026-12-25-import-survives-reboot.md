## 2026-12-25 — The archive import survives a restart of its host

- The startup import of the retained archives compared each file's device number as well as its inode, and stopped with "Archive identity changed" when they differed. macOS can give the same volume a new device number at each boot. On the Wafer deployment every start since its 20 Dec reboot stopped there: the history source read `partial`, and the lease fold started again from the beginning each time. The inode and the saved offset now identify the file (samcloud task 1814).
- The lease and tick folds run before the import of the other archives. They take seconds, and the import of a large queue archive no longer holds them back.
