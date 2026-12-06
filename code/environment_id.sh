{
    echo "=== DATE ==="
    date -Is

    echo "=== OS ==="
    cat /etc/os-release

    echo "=== KERNEL ==="
    uname -a

    echo "=== CPU ==="
    lscpu

    echo "=== GCC ==="
    gcc --version

    echo "=== MAKE ==="
    make --version

    echo "=== PYTHON ==="
    python --version

    echo "=== GIT ==="
    git rev-parse HEAD
    git status --short
} > results/evidence/environment.txt
