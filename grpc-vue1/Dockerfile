FROM node:18

WORKDIR /app

COPY package.json package-lock.json ./

RUN npm install

# Copy the rest of the application code into the container
COPY . .

RUN npm run build

EXPOSE 8080

# Run the serve script
CMD ["npm", "run", "serve"]

