# Use the official Python image from the Docker Hub
FROM python:3.11-slim

# Set the working directory in the container
WORKDIR /app

# Copy the requirements file into the container
COPY req.txt .

# Install the required Python packages
RUN pip install --no-cache-dir -r req.txt

# Copy the rest of the application code into the container
COPY . .

# Run the client.py script
CMD ["python", "client.py"]
