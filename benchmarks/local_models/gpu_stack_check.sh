#!/usr/bin/env bash
# The whole stack on this machine's NVIDIA GPU, built from this checkout:
# what deploy.sh finds and says, what the setup page suggests, and one real
# request per surface (`mirobody doctor --probe`) with each size answering.
# Run after benchmarks/local_models/gpu_check.py, which has downloaded the
# models into the volume this stack loads them from.
#
#   bash benchmarks/local_models/gpu_stack_check.sh
#
# Writes ~/mirobody-gpu-check/stack-<time>/ and a .tar.gz of it. Uses the
# checkout's .env (deploy.sh creates it); MIROBODY_IMAGE names the image it
# builds, mirobody:gpu-check unless set.
set -euo pipefail
cd "$(dirname "$0")/../.."

out="${OUT:-$HOME/mirobody-gpu-check}/stack-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$out"
say() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$out/steps.txt"; }

git log -1 --format='%h %s' > "$out/checkout.txt"
python3 -I mirobody/utils/config/hardware.py > "$out/hardware.txt" 2>&1 || true
say "hardware: $(tail -n 1 "$out/hardware.txt")"

# A container left by gpu_check.py would hold the GPU.
docker rm -f mirobody-gpu-check >/dev/null 2>&1 || true

image="${MIROBODY_IMAGE:-mirobody:gpu-check}"
# deploy.sh builds the image only when it can neither find nor pull it: an
# image left by an earlier run would hide the checkout's new code.
docker image rm -f "$image" >/dev/null 2>&1 || true
say "deploy.sh with the local profile, building ${image} from this checkout"
COMPOSE_PROFILES=local MIROBODY_IMAGE="$image" ./deploy.sh 2>&1 | tee "$out/deploy.txt"
grep '^LOCAL_HARDWARE=' .env > "$out/env-hardware.txt" || say "no LOCAL_HARDWARE in .env"

token="$(sed -n 's/^SETUP_TOKEN=//p' .env | head -n 1)"
port="$(sed -n 's/^MIROBODY_HOST_PORT=//p' .env | head -n 1)"
port="${port:-18060}"
curl --noproxy '*' -fsS -H "X-Setup-Token: ${token}" "http://127.0.0.1:${port}/api/setup" > "$out/setup.json"
python3 - "$out/setup.json" <<'EOF' | tee -a "$out/steps.txt"
import json, sys
local = json.load(open(sys.argv[1]))["data"]["local"]
print("machine:", json.dumps(local.get("machine"), ensure_ascii=False))
print("sizes:", [(t["id"], t["agent"]) for t in local.get("tiers") or []])
EOF

for size_model in small:minicpm5-2b medium:minicpm5-15b-a2.5b large:qwen4-35b-a3b; do
    size="${size_model%%:*}"
    model="${size_model#*:}"
    say "doctor --probe with ${size} (${model}) answering"
    # Twice: the first run includes the model's load. On 2026-12-10 its vision
    # line read FAIL for both text-only sizes, an image sent before the router
    # said the model cannot see (fixed in dispatch.vision_extract); both runs
    # should now pass.
    for attempt in 1 2; do
        docker compose exec -T -e LOCAL_MODEL="$model" mirobody mirobody doctor --probe \
            > "$out/doctor-${size}-${attempt}.txt" 2>&1 || true
    done
    nvidia-smi --query-gpu=memory.used,memory.total --format=csv,noheader >> "$out/doctor-${size}-2.txt" || true
    tail -n 25 "$out/doctor-${size}-2.txt" | tee -a "$out/steps.txt"
done

docker compose logs --no-color --tail 2000 llama > "$out/llama.log" 2>&1 || true
docker compose ps > "$out/compose-ps.txt" 2>&1 || true
tar -czf "${out}.tar.gz" -C "$(dirname "$out")" "$(basename "$out")"
say "done: ${out}.tar.gz"
