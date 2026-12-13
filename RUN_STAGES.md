# Run ETL stages individually on Windows

The Pipeline enforces POSIX owner-only file permissions, so run its Python ETL from **WSL2/Ubuntu**, not native Windows Python or PowerShell. Keep the code and sample files in WSL's Linux filesystem under `~/`—not in `/mnt/c/`.

## Set up once

From PowerShell, launch Ubuntu with `wsl`. If using the downloadable ZIP, extract it inside WSL into a new folder (replace `<WindowsUser>` with your Windows account name):

```bash
mkdir -p ~/SmartStock-Pipeline
cd ~/SmartStock-Pipeline
python3 -c "from zipfile import ZipFile; ZipFile('/mnt/c/Users/<WindowsUser>/Downloads/SmartStock-Pipeline-Code-and-Samples-Individual-Stages.zip').extractall('.')"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

If you cloned this repository inside WSL instead, just `cd` to its root and create/activate the virtual environment and install requirements. No `.env` or database is needed for the sample commands below.

## Run one stage at a time

Run these individually from the repository/bundle root:

```bash
bash ./RUN_STAGE.sh stage1-success
bash ./RUN_STAGE.sh stage2-transform
bash ./RUN_STAGE.sh stage3-preflight
```

To test validation failure:

```bash
bash ./RUN_STAGE.sh stage1-failed
```

That command should report the injected errors and return exit code `1`; this is the intended failure result.

- `stage1-success` / `stage1-failed` validate the supplied CSV fixtures only; they do **not** query a database for source extraction.
- `stage2-transform` runs the real transformer on the valid fixture and leaves the output under `sample_datasets/run_outputs/`.
- `stage3-preflight` checks the packaged Stage 2 handover's manifest, schemas, counts, and checksums without connecting to PostgreSQL. To check a fresh Stage 2 output instead, pass the output path printed by `stage2-transform`:

```bash
bash ./RUN_STAGE.sh stage3-preflight "/path/printed/by/stage2-transform/output"
```

`RUN_SAMPLES.sh` runs the positive and expected-negative checks together. For actual database-backed Stage 1 extraction or Stage 3 warehouse loading, use the separate CLI instructions in `README.md` and configure a dedicated test database and its required settings yourself. These sample-stage scripts intentionally perform **no PostgreSQL load**.
