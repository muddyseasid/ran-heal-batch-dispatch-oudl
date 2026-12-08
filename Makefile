.PHONY: test demo bench fuzz batch serve clean

PYTHON ?= python3

test:
	PYTHONPATH=src $(PYTHON) -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=src $(PYTHON) -m ran_heal_frames.cli demo

bench:
	PYTHONPATH=src $(PYTHON) -m ran_heal_frames.cli bench --items 600

fuzz:
	PYTHONPATH=src $(PYTHON) -m ran_heal_frames.cli fuzz --seed 42 --iterations 40

batch:
	PYTHONPATH=src $(PYTHON) -m ran_heal_frames.cli batch --seed 42 --items 600

serve:
	PYTHONPATH=src $(PYTHON) -m ran_heal_frames.cli serve --host 0.0.0.0 --port 8000

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
