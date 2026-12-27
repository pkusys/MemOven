# MemOven on CloudLab

## Environment

The kick-the-tires check and the recommended `3h4` evaluation use the same five-node cluster. Register the coordinator's [SSH public key with CloudLab](https://docs.cloudlab.us/users.html) before instantiating the experiment. Keep the private key on the coordinator.

[Create a CloudLab profile](https://docs.cloudlab.us/creating-profiles.html) from [`profile.py`](profile.py) and instantiate it with the defaults: one controller and four workers on Ubuntu 24.04 `d430` nodes.

Use dedicated nodes with outbound HTTPS. For each `3h4` case, allow 28 GiB of free disk space on the controller and 7 GiB per worker after the build. Budget 7 GiB per case on the [Linux coordinator](../README.md#getting-started-instructions), which retains results across runs.

## Deployment

From the coordinator, verify the SSH host keys and confirm noninteractive access to all five nodes.

In the repository root on the coordinator, create `logins.local` using the SSH logins from the CloudLab portal, one per line. List the controller first, then workers in numeric order:

```text
user@controller-host
user@worker01-host
user@worker02-host
user@worker03-host
user@worker04-host
```

Run the following commands on the coordinator. `--prepare` requires noninteractive sudo on workers for temporary container helpers and, where needed, an AppArmor profile.

```bash
python3 -BS ae.py inventory logins.local --workers 4
python3 -BS ae.py deploy --prepare
```

After `DEPLOYED 4 workers`, keep `cluster.local.json` and continue with the [live check](../README.md#getting-started-instructions) or [full evaluation](../README.md#detailed-instructions).

## Optional configurations

For [`3h16` or `24h16`](../EVALUATION_GUIDE.md#other-configurations), set **Workers** to 16 and list all 17 logins. Replace `--workers 4` with `--workers 16 --out large.local.json` in `inventory`. Add `--cluster large.local.json` to `deploy`, `run`, and cleanup commands.

For `24h16`, also enable **Add storage for a 24-hour replay** in the profile, verify that `/mo` is mounted on each node, and add `--scratch /mo` to `inventory`.

## Troubleshooting and cleanup

- **Interrupted deployment:** after the driver exits, repeat `deploy` with `--resume` and the original inventory.
- **Interrupted replay:** after the driver exits, use `python3 -BS ae.py runs` to identify the incomplete run. Check `results/<run-id>/attempt.json`:
  - If `drained` is `true` and collection or verification was interrupted, run `python3 -BS ae.py recover results/<run-id>`.
  - If `drained` is absent or `false` and cleanup is pending, run `python3 -BS ae.py cleanup results/<run-id>`.
- **Finished evaluation:** after collecting results, run `python3 -BS ae.py purge` and release the reservation in CloudLab. The coordinator keeps the collected results.
