# ============================================================
# run_tests.py — Maven Market Test Runner
# Execute with: %run or as a Databricks notebook
# ============================================================
import subprocess, sys

def run_pytest():
    """Run the full test suite with verbose output and coverage."""
    test_dir = "/Workspace/Maven-market/maven-market/tests"
    src_dir  = "/Workspace/Maven-market/maven-market/src"

    result = subprocess.run(
        [
            sys.executable, "-m", "pytest",
            test_dir,
            "-v",
            "--tb=short",
            f"--cov={src_dir}",
            "--cov-report=term-missing",
            "--cov-config=/dev/null",
            "-x",            # stop on first failure (remove for full run)
            "--no-header",
        ],
        capture_output=True,
        text=True,
        cwd=test_dir,
    )

    print(result.stdout)
    if result.stderr:
        print("STDERR:", result.stderr[-2000:])
    return result.returncode

if __name__ == "__main__":
    rc = run_pytest()
    print(f"\nExit code: {rc}")
