from setuptools import find_packages, setup
import os

# Get the absolute path to the directory containing this file
here = os.path.abspath(os.path.dirname(__file__))

with open(os.path.join(here, "README.md"), encoding="utf-8") as f:
    long_description = f.read()

# Hardcode requirements instead of reading from file
requirements = [
    "idc-index>=0.14",
    "numpy",
    "pandas",
    "psycopg2-binary",
    "python-dotenv",
    "requests",
    "retry",
    "rich",
]

setup(
    name="med-minds",  # Changed from minds to med-minds
    version="0.3.0",  # IDC through idc-index; update() replaces tables
    description="A package for downloading and processing multimodal oncology data from the MINDS database",
    package_dir={"": "app"},
    packages=find_packages(where="app"),
    install_requires=requirements,
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/lab-rasool/MINDS",
    author="Aakash Tripathi",
    author_email="aakash.tripathi@moffitt.org",
    license="MIT",
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Science/Research",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
    ],
    python_requires=">=3.10",
)
