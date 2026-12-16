# Generative Neuromorphic Programming of Mammalian Cells

This release contains a standalone statistical analysis, the 64 error measurements needed to run it and a source snapshot of the general-purpose Broodmon job runner. The example reproduces the three median prediction errors in “Generalization across circuits and cells”. It starts from previously computed errors. Model training, model inference, experimental measurements and the full study archive are outside this release.

## Requirements and installation

The example uses only the Python standard library. Tested with CPython 3.14.3 on macOS 15.4.1 (Apple silicon). No third-party dependencies, special hardware, credentials or network access are required to run it.

Download and unpack the source ZIP. From the directory containing this README, create an isolated environment with Python already installed.

    python3 -m venv --without-pip env

No package installation is needed. Environment creation took a median of 0.043 seconds over five clean runs on the test computer, excluding download and Python installation.

## Run the demo

    env/bin/python summarize.py errors.csv

The median runtime was 0.039 seconds over five runs. Expected output is tab-separated and included in expected.tsv.

    Group    N    Median    Min      Max
    ARPE-19  28   0.031     0.019    0.058
    CHO      12   0.044     0.029    0.064
    HEK293   24   0.045     0.025    0.085

To check the result on macOS or Linux, run the two commands below. A successful comparison produces no output.

    env/bin/python summarize.py errors.csv > observed.tsv
    diff -u expected.tsv observed.tsv

## Data and interpretation

The included CSV contains all rows in the three model comparison groups from the study analysis table repro_comparisons.csv. Only the group label and the previously computed grid root mean squared error (gRMSE) are included. Rows are sorted by group and value. The script implements the grouped summary from the paper-jobs reproducibility analysis using the standard library. For each group it counts observations and calculates the median, minimum and maximum before rounding to three decimal places. For an even number of values the median is the mean of the two central values.

N counts error observations, including repeated measurements. The study compared 12 circuits. The ranges are observed minima and maxima, not confidence intervals.

## Use your own data

Supply a UTF-8 CSV with a header and one row per observation. Use a nonempty group label and a finite, nonnegative numeric grmse value. Extra columns are ignored.

    group,grmse
    A,0.12
    A,0.20
    B,0.07

Save the file as my-data.csv and run the following command.

    env/bin/python summarize.py my-data.csv

## Other software

The broodmon directory contains a separate source snapshot of the job runner at revision ad9a5f747baff746e18999cc1b88709b6a31d669. Its own README and pyproject.toml cover that package. The statistical example runs independently. The MIT license covers the software in this repository.
