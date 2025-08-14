#!/bin/bash
# Entrypoint for sentiment analysis and potential RL model

# Run data generation
python3 data_generator.py

# Run sentiment analysis MapReduce simulation
python3 mapreduce_sentiment.py

# Optional: Additional startup commands for the RL model
# python3 rl_autoscaler.py

# Keep container alive if needed
tail -f /dev/null