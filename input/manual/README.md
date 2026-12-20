# Manual input

The isolated demo writes a real I02 ready file under the selected checkout's ignored `runtime/inbox/<run>/ready/` directory. Use `scripts\demo.cmd %RUN% manual` after the adapter is ready. Enter valid tags at the prompt. The selected adapter removes input after terminal handling, so the ready directory can be empty after a delivery. Inspect the acknowledged synthetic value in the Kafka observation session.

For a Linux checkout the spool resides on the WSL filesystem. The protected genuine Mode A spool is in the dedicated NiFi runtime. The isolated command never selects it.
