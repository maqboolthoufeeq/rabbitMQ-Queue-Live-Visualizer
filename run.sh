#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────
#  RabbitMQ Queue Demo  —  run.sh
#
#  Usage:  ./run.sh
#
#  Prerequisites:  Docker + Docker Compose
# ─────────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ─── Colors ─────────────────────────────────────────────────────
R='\033[91m'   # red
G='\033[92m'   # green
Y='\033[93m'   # yellow
C='\033[96m'   # cyan
B='\033[1m'    # bold
D='\033[2m'    # dim
X='\033[0m'    # reset

# ─── Helpers ────────────────────────────────────────────────────

banner() {
    echo ""
    echo -e "${C}${B}╔══════════════════════════════════════════════════╗"
    echo    "║          RabbitMQ Queue Demo                     ║"
    echo    "║          Educational Queue Simulator             ║"
    echo -e "╚══════════════════════════════════════════════════╝${X}"
    echo ""
}

wait_for_rabbitmq() {
    local compose_file=$1
    echo -e "  ${D}Waiting for RabbitMQ to start...${X}"
    local i
    for i in $(seq 1 30); do
        if docker compose -f "$compose_file" exec -T rabbitmq \
               rabbitmq-diagnostics ping --silent > /dev/null 2>&1; then
            echo -e "\r  ${G}✓ RabbitMQ is ready!${X}                    "
            return 0
        fi
        printf "\r  ${D}Attempt %d/30...${X}" "$i"
        sleep 2
    done
    echo -e "\n  ${R}ERROR: RabbitMQ did not start in time.${X}"
    return 1
}

teardown() {
    local compose_file=$1
    echo -e "\n  ${Y}Stopping containers...${X}"
    docker compose -f "$compose_file" down --remove-orphans 2>/dev/null || true
    echo -e "  ${G}Done.${X}\n"
}

ask_teardown() {
    local compose_file=$1
    echo ""
    read -rp "  Stop all containers now? [y/N]: " answer
    answer=$(echo "$answer" | tr '[:upper:]' '[:lower:]')
    if [[ "$answer" == "y" ]]; then
        teardown "$compose_file"
    else
        echo -e "  ${D}Containers still running."
        echo -e "  To stop:  docker compose -f $compose_file down${X}"
        echo ""
    fi
}

stop_any_running() {
    # Clean up leftover containers from a previous run to avoid port conflicts
    docker compose -f "$SCRIPT_DIR/deploy/single-worker/docker-compose.yml" \
        down --remove-orphans 2>/dev/null || true
    docker compose -f "$SCRIPT_DIR/deploy/multi-worker/docker-compose.yml" \
        down --remove-orphans 2>/dev/null || true
}

stop_all_containers() {
    echo ""
    echo -e "  ${Y}Stopping all demo containers...${X}"
    docker compose -f "$SCRIPT_DIR/deploy/single-worker/docker-compose.yml" \
        down --remove-orphans 2>/dev/null || true
    docker compose -f "$SCRIPT_DIR/deploy/multi-worker/docker-compose.yml" \
        down --remove-orphans 2>/dev/null || true
    docker compose -f "$SCRIPT_DIR/deploy/webui/docker-compose.yml" \
        down --remove-orphans 2>/dev/null || true
    echo -e "  ${G}All containers stopped.${X}\n"
}

# ─────────────────────────────────────────────────────────────────
#  OPTION 1 — Single Worker
# ─────────────────────────────────────────────────────────────────

run_single_worker() {
    local compose_file="$SCRIPT_DIR/deploy/single-worker/docker-compose.yml"

    echo ""
    echo -e "${B}Select which queues to simulate:${X}"
    echo ""
    echo "  1)  CRITICAL only"
    echo "      └─ one queue, one priority level"
    echo ""
    echo "  2)  CRITICAL + MEDIUM"
    echo "      └─ two priority levels — watch critical drain first"
    echo ""
    echo "  3)  ALL queues  (CRITICAL + MEDIUM + LOW)"
    echo "      └─ full three-level priority ordering (most educational)"
    echo ""
    read -rp "  Your choice [1-3]: " queue_choice

    local queues label
    case "$queue_choice" in
        1) queues="critical"            ; label="CRITICAL only" ;;
        2) queues="critical,medium"     ; label="CRITICAL + MEDIUM" ;;
        3) queues="critical,medium,low" ; label="ALL queues  (CRITICAL + MEDIUM + LOW)" ;;
        *)
            echo -e "\n  ${R}Invalid choice.${X}"
            return 1
            ;;
    esac

    echo ""
    echo -e "  ${C}${B}Mode:   Single Worker${X}"
    echo -e "  ${C}Queues: ${label}${X}"
    echo ""

    echo -e "  ${D}Building image and starting services...${X}"
    docker compose -f "$compose_file" up -d --build rabbitmq redis worker webui

    wait_for_rabbitmq "$compose_file"

    # Give the worker a few seconds to fully initialise before tasks arrive
    echo -e "  ${D}Letting the worker warm up...${X}"
    sleep 4

    echo ""
    echo -e "  ${G}${B}✓ Web UI ready:  http://localhost:5902${X}"
    echo -e "  ${D}Open the URL in your browser — live logs will appear when the simulation starts.${X}"
    echo ""

    # Run the simulation (simulator service mounts single-worker.py)
    QUEUES="$queues" docker compose \
        -f "$compose_file" \
        --profile sim \
        run --rm simulator

    ask_teardown "$compose_file"
}

# ─────────────────────────────────────────────────────────────────
#  OPTION 2 — Multi Worker
# ─────────────────────────────────────────────────────────────────

run_multi_worker() {
    local compose_file="$SCRIPT_DIR/deploy/multi-worker/docker-compose.yml"

    echo ""
    echo -e "  ${C}${B}Mode:  Multi Worker  (3 dedicated workers, one per queue)${X}"
    echo ""

    echo -e "  ${D}Building image and starting services...${X}"
    docker compose -f "$compose_file" up -d --build \
        rabbitmq redis worker-critical worker-medium worker-low webui

    wait_for_rabbitmq "$compose_file"

    echo -e "  ${D}Letting workers warm up...${X}"
    sleep 4

    echo ""
    echo -e "  ${G}${B}✓ Web UI ready:  http://localhost:5902${X}"
    echo -e "  ${D}Open the URL in your browser — live logs will appear when the simulation starts.${X}"
    echo ""

    docker compose \
        -f "$compose_file" \
        --profile sim \
        run --rm simulator

    ask_teardown "$compose_file"
}

# ─────────────────────────────────────────────────────────────────
#  Main Menu
# ─────────────────────────────────────────────────────────────────

banner

echo -e "${B}Choose a simulation mode:${X}"
echo ""
echo "  1)  Single Worker"
echo "      └─ One Celery worker manages all priority queues"
echo "         Shows: sequential processing, priority ordering"
echo "         Web UI → http://localhost:5902"
echo ""
echo "  2)  Multi Worker"
echo "      └─ One dedicated Celery worker per queue (3 total)"
echo "         Shows: parallel processing, queue isolation"
echo "         Web UI → http://localhost:5902"
echo ""
echo "  3)  Stop all containers"
echo "      └─ Tear down any running demo containers"
echo ""
echo "  4)  Exit"
echo ""

read -rp "  Your choice [1-4]: " main_choice

case "$main_choice" in
    1) run_single_worker ;;
    2) run_multi_worker  ;;
    3) stop_all_containers ;;
    4)
        echo -e "\n  ${D}Bye!${X}\n"
        exit 0
        ;;
    *)
        echo -e "\n  ${R}Invalid option. Run ./run.sh again.${X}\n"
        exit 1
        ;;
esac
