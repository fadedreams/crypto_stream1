# Use the official Node.js image from the Docker Hub
FROM node:18-slim

# Set the working directory in the container
WORKDIR /app

# Copy the package.json and package-lock.json files into the container
COPY package*.json ./

# Install the required Node.js packages
RUN npm install

# Copy the rest of the application code into the container
COPY . .

# Run the client.js script
CMD ["node", "src/client.js"]
