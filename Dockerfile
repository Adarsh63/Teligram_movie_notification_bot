# 1. Use an official lightweight Python runtime as a base image
FROM python:3.11-slim

# 2. Set environment variables to optimize Python behavior inside the container
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# 3. Set the working directory inside the container
WORKDIR /app

# 4. Copy only the requirements file first to leverage Docker layer caching
COPY requirements.txt .

# 5. Install the application dependencies
RUN pip install --no-cache-dir -r requirements.txt

# 6. Copy the rest of the application source code into the container
COPY . .

# 7. Expose the port your app runs on (optional, change as needed for web apps)
EXPOSE 8000

# 8. Define the command to run the application
CMD ["python", "backend.py"]
