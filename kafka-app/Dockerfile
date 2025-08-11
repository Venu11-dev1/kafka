# Use a slim Python 3.10 base image to keep the image size small
FROM python:3.10-slim

# Set the working directory inside the container to /app
WORKDIR /app

# Copy all files from the host into the /app directory of the container
COPY . .

# Install all Python dependencies listed in requirements.txt
# --no-cache-dir is used to reduce image size by not storing pip cache
RUN pip install --no-cache-dir -r requirements.txt

# Default command to run when the container starts
# This will execute main.py using Python
CMD ["python3", "main.py"]
