import argparse

parser = argparse.ArgumentParser()
parser.add_argument("--gpu-usd-hour", type=float, default=1.006)
parser.add_argument("--cpu-usd-hour", type=float, default=0.192)
parser.add_argument("--gpu-seconds", type=float, default=45)
parser.add_argument("--cpu-seconds", type=float, default=300)
args = parser.parse_args()
elapsed = args.gpu_seconds + 2.5
gpu = args.gpu_usd_hour * elapsed / 3600
cpu = args.cpu_usd_hour * args.cpu_seconds / 3600
print(f"gpu_cost={gpu:.4f} usd; cpu_cost={cpu:.4f} usd; gpu_utilization={args.gpu_seconds / elapsed:.1%}")
print(f"gpu_cheaper={gpu < cpu}; query_above_30s_heuristic={args.gpu_seconds >= 30}")
