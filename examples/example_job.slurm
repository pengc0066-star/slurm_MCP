#!/bin/bash
#SBATCH --job-name=mcp_test
#SBATCH --partition=<your_partition>
#SBATCH --time=00:02:00
#SBATCH --output=slurm-%j.out

echo "hello from mcp"
hostname
sleep 3
