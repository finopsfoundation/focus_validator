echo "===== MyPy ======="
poetry run mypy focus_validator/ tests/
echo "=================="
echo ""

echo "===== iSort ======"
poetry run isort focus_validator/ tests/ -c
echo "=================="
echo ""

echo "===== Black ======"
poetry run black focus_validator/ tests/ --check
echo "=================="
echo ""

echo "==== Flake8 ======"
poetry run flake8 focus_validator/ tests/
echo "=================="
echo ""

