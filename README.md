# geddes2-migration

Copies Kubernetes PersistentVolumeClaims from Purdue RCAC's Geddes cluster to
Geddes2, and verifies each copy: contents, owners, groups and permissions,
compared on both clusters. It also reports which volumes, or which directories
of a large volume, already match.

It runs from a checkout on any machine with `kubectl` access to both clusters.
Everything it creates in the namespace is short-lived, labelled
`app=pvc-migrate` or `app=pvc-compare-scan`, and deleted when the run ends;
a run that cannot confirm the deletion exits non-zero with `LEFT BEHIND` in
its log and the command that removes the rest.

| File | What it is |
| --- | --- |
| `migrate.py` | Copies one PVC, or one directory of it: preflight, copy, verify, commit, cleanup |
| `agent.py` | The in-pod half of `migrate.py`, one role per pod |
| `compare.py` | Fingerprints the PVCs on both clusters, or lists one CephFS PVC's directories |
| `scan.py`, `dirs.py` | The in-pod halves of `compare.py` |
| `config.py` | Reads the settings file |
| `migration.example.toml` | Every setting, commented |
| `localtest.sh` | `agent.py` end to end in Docker, the target limited to what Geddes2 admits |
| `LICENSE` | MIT |

## Requirements

- Python 3.11 or newer; no packages beyond the standard library.
- `kubectl` contexts for Geddes and Geddes2, each allowed to create and delete
  Pods, Jobs, Deployments, Services, ConfigMaps and Secrets in the namespace,
  and to read PVCs, Pods and Events there.
- The PVC on Geddes2 already exists, or `--create-target` creates it.

## Setup

```bash
cp migration.example.toml migration.toml
```

Set `namespace`, the two contexts if yours are not named `geddes` and
`geddes2`, and any node selector or tolerations your pods need. Every command
reads `migration.toml`, or `$GEDDES2_MIGRATION_CONFIG`, or `--config FILE`.

## Migrating a volume

```bash
python3 migrate.py NAME                              # plan only
python3 migrate.py NAME --execute                    # copy + verify into staging
python3 migrate.py NAME --execute --commit           # ... then put it in place
python3 migrate.py NAME --abort                      # drop staging
```

A run serves the Geddes volume read-only from an rsync daemon behind a
LoadBalancer in the private pool, with a password generated for that run. On
Geddes2, worker pods pull it into `.pvc-migrate/staging` on the target volume
with `rsync --fake-super`. Every staged entry stays owned by root, and its real
owner, group and mode are kept in the `user.rsync.%stat` extended attribute. A
staging pass can rerun any number of times, while the volume is in use, and
copies only what changed. The shards copy in parallel, and one last pass over the
whole tree joins hard links that span shards. Sockets, FIFOs and device files
belong to running processes and are neither copied nor fingerprinted.

Verify computes a fingerprint of every shard on both clusters, from contents,
owners, modes and the link count of every hard-linked file. With `--commit`, a
run that finds a differing shard stops before committing, and the next run
recopies it. Without `--commit`, a shard that changed during the copy is
reported and the run still succeeds: staging is a head start, and a later run
sends only what changed since.

`--commit` needs the volume's writers stopped on both clusters, or
`--allow-writers`. It then applies the real owners and modes, deepest entries
first. Under a journal that rolls back on any error, it moves the target's
existing top-level entries aside and the staged ones into place. Last, it
deletes what it replaced and gives the volume root the source root's owner and
mode. A commit that fails after it began applying owners and modes can be
neither resumed nor aborted: run again with `--reset`, which empties the target
(or the `--subpath` directory) before copying.

Geddes2 removes every capability from a container unless it asks for one, and
refuses `DAC_OVERRIDE`, `DAC_READ_SEARCH` and `SYS_ADMIN`. The Geddes2 pods ask
for `CHOWN`, `FOWNER` and `FSETID`, which it admits; `FSETID` keeps a setgid
bit on a directory whose group root is not in.

Each run appends a line to `out/migrations.jsonl`: what ran, how much it
copied, and how it ended.

## Creating the target PVC

`--create-target` creates a missing Geddes2 PVC from the source's labels,
annotations, storage class, size and access modes, leaving out what Geddes set
when it bound the volume and the labels by which Flux or Helm on Geddes owns it. `[storage_classes]` in the config maps a Geddes class
to another on Geddes2, and the first `[[targets]]` rule whose `match` pattern
names the PVC sets its size, class or access modes.

A JupyterHub user home moves before the user's first spawn on Geddes2: when the
PVC KubeSpawner would create already exists, it uses that one as it is.

```bash
python3 migrate.py claim-NAME --execute --create-target   # create, copy, verify
python3 migrate.py claim-NAME --execute --commit          # with no session on either cluster
```

## Copying ahead of a cutover

A volume still in use can be staged now and committed later:

```bash
python3 migrate.py NAME --execute            # now, while it is in use: copy into staging
python3 migrate.py NAME --execute --commit   # at cutover, writers stopped: send what changed, commit
```

`compare.py` shows such a volume as staged until a commit puts it in place.
A committed volume that changed on Geddes since takes a full copy again, so
commit early only what nobody is still writing to.

## Moving one directory of a shared volume

`--subpath DIR` migrates one directory of a volume as if it were the whole
volume: both clusters mount the volume with `subPath: DIR`, so staging, verify
and commit see only that directory, and its own owner and mode come over last.
A missing target directory is created by the kubelet.

```bash
python3 migrate.py shared-data --subpath users/NAME --execute --commit
```

The volume's mounters say nothing about one directory, so `--subpath` does not
check them: commit only a directory nobody is writing to. `compare.py
--directories` shows when each one last changed. A file hard-linked from outside
the directory keeps a link count the copy cannot match, so its verify fails.

## Many volumes at once

`--batch FILE` runs one migration per line of FILE, a few at a time
(`--parallel`, 4 by default), with the other options given. A line is a PVC
name, or a PVC name and a directory. A run that fails is retried once.

```bash
python3 migrate.py --batch homes.txt --execute --commit --parallel 6
```

Each run's output goes to `out/batch-logs/`, and one line per run to
`out/batch-results.jsonl`.

## Tuning

| Option | Effect |
| --- | --- |
| `--shard-depth N` | Directories at depth N are the units of work, spread over the workers |
| `--workers N` | Copy and fingerprint pods on each cluster (1 for a single-node volume in use) |
| `--source-replicas N` | rsync daemon pods; a ReadWriteMany source only |
| `--verify meta` | Fingerprint size and modification time, not contents; rsync checksums each file in transit |
| `--exclude-node NODE` | Keeps the run's pods off a node, such as one that cannot pull the image |
| `--reset` | With `--execute`: deletes everything on the target, or in `--subpath`, before copying |

## Checking which volumes match

```bash
python3 compare.py                                   # every PVC in the namespace
python3 compare.py --only NAME ... --merge           # some PVCs, keeping the other rows
```

Each PVC that exists on both clusters gets one read-only pod per side, placed
on the node of the pod already using it, so single-node volumes attach. A
volume matches only if every path, type, owner, group, permission and content
matches, hard-linked files included. Files up to 64 MiB are hashed whole; larger ones by their size,
modification time, first MiB and last MiB. PVCs of 1 TiB or more are listed but
not walked, and `skip` in the config leaves PVCs out.

Root on Geddes2 cannot read another user's private files. A Geddes2 volume with
unreadable entries is read again as the owner of most of them; whatever stays
unreadable is counted and keeps the volume from showing as in sync.

Results go to `out/compare.json` and one row per PVC to `out/compare.csv`.

## Listing a large volume's directories

```bash
python3 compare.py --directories NAME --depth 2
```

lists every directory at that depth of a CephFS PVC on both clusters, with
CephFS's own totals for each (bytes, entries, last change), in seconds and
without walking them. CephFS counts a hard-linked file once, where it was
created, so a directory holding links shows fewer entries than it has paths.
Files above that depth are totalled per parent, and the
output says how many bytes no listed entry holds, so a migration plan built
from it misses nothing. A directory shows as in sync once a committed
`migrate.py --subpath` run verified it and its totals, owner and mode still
agree. A directory whose latest run copied without committing shows as staged.
Results go to `out/directories-NAME.json` and `.csv`.

## Checking chosen directories

```bash
python3 compare.py --paths NAME users/a users/b --meta   # one fingerprint per directory, both clusters
```

fingerprints each directory of a PVC by itself, with one read-only pod per
directory and side, so a large volume can be checked a few directories at a
time. `--meta`, here or with a whole-volume comparison, keys each file by its size
and modification time instead of its contents and reads no file, which costs a
metadata walk and nothing more; it misses only a change that keeps both. Results go to `out/paths-NAME.json` and
`.csv`, and `--merge` keeps earlier rows.

## Testing

```bash
uv run pytest
./localtest.sh
```

`localtest.sh` needs Docker.
