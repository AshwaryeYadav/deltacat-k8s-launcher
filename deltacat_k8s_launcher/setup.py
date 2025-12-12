"""
Setup script for DeltaCAT Kubernetes Launcher.
"""

from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="deltacat-k8s-launcher",
    version="1.0.0",
    author="DeltaCAT Team",
    description="DeltaCAT Kubernetes Auto-Scaling Launcher",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/deltacat/deltacat-k8s-launcher",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: Apache Software License",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.10",
    install_requires=[
        "kubernetes>=28.0.0",
        "boto3>=1.28.0",
        "ray[default]>=2.9.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.0.0",
            "pytest-cov>=4.0.0",
            "black>=23.0.0",
            "mypy>=1.0.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "deltacat-launch=deltacat_k8s_launcher.cli:main",
        ],
    },
)

