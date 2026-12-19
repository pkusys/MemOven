# MemOven on CloudLab

Follow the CloudLab guides for [account setup](https://docs.cloudlab.us/users.html) and [creating a profile](https://docs.cloudlab.us/creating-profiles.html). Use [profile.py](profile.py) as the profile source.

## Cluster settings

The profile requests 17 Ubuntu 22.04 hosts on one private LAN. Use Emulab d430 nodes in Utah, or set `HARDWARE` to `"xl170"` for CloudLab Utah. Allow more than 24 hours per full run to include setup and log collection.

| Host | Role | Private IP | Local disk at `/mo` |
| --- | --- | --- | ---: |
| `controller` | C++ controller, driver and Kafka | 10.10.1.1 | 160 GB |
| `worker01`–`worker16` | Python Invoker and rootless containerd | 10.10.1.2–17 | 48 GB each |

Use the portal hostnames for SSH and [nodes.yaml](nodes.yaml) for experiment traffic. Workers connect to the controller on TCP 39192. Keep the same hardware across runs.

## Host preparation

- **All hosts** need CPython 3.11, synchronized clocks and a short writable directory under `/mo`. Use an ordinary user account. Check that the CPU IDs in the node file select eight distinct physical cores per host.
- **Controller** needs Git LFS, OpenJDK 17, OpenSSL, curl, build-essential, binutils, pkg-config, libssl-dev, zlib1g-dev and libseccomp-dev.
- **Workers** need uidmap, dbus-user-session, subordinate UID/GID ranges, user namespaces and a file descriptor limit of at least 32,768. Enable cgroup v2 delegation for CPU, memory and PIDs. If needed, install [delegate.conf](delegate.conf) as a systemd drop-in for the experiment account’s `user@UID.service` and restart the user manager before starting workers.

On an existing Linux cluster, adapt [config/nodes.json](../config/nodes.json) to your hosts. [Continue to the experiment guide](../EVALUATION_GUIDE.md).
