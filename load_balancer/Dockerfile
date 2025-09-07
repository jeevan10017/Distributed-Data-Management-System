FROM postgres:16.2-alpine

# Install Node.js and npm
RUN apk add --no-cache nodejs npm

# Set up application directory
WORKDIR /app

# Copy package files and install dependencies
COPY package*.json ./
RUN npm install

# Copy application source code
COPY src ./src
COPY init/ /docker-entrypoint-initdb.d/
COPY entrypoint.sh .
RUN chmod +x entrypoint.sh

# Expose the application port
EXPOSE 5000

# Set the entrypoint
ENTRYPOINT ["./entrypoint.sh"]