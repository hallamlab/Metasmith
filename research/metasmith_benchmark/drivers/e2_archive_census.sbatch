#!/bin/bash
#SBATCH --account=def-account
#SBATCH --job-name=e2_archive_census
#SBATCH --cpus-per-task=1
#SBATCH --mem=16G
#SBATCH --time=3:00:00
#SBATCH --output=/scratch/user/bench/archive/e2/census.%j.log
# Read-only census of E2 products in the cami task cache.
set -uo pipefail
cd /scratch/user/bench/archive/e2
echo "START $(date -Is) $(hostname)"
~/bench_client_env/bin/python -u e2_archive.py census --cache /scratch/user/cami/metasmith/task_cache --out archive_manifest.tsv
echo "EXIT $? $(date -Is)"
