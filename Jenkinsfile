pipeline {
    agent any

    stages {
        stage('Checkout Code') {
            steps {
                echo 'Đang copy mã nguồn dự án vào thư mục build...'
                sh 'cp -r /app/package.json /app/producer.js /app/consumer.js /app/server.js /app/public /app/Dockerfile-webapp .'
            }
        }
        
        stage('Install Environment') {
            steps {
                echo 'Đang cài đặt thư viện rà quét lỗi...'
                sh 'npm install'
            }
        }
        
        stage('Run Automated Tests') {
            steps {
                echo 'Bắt đầu kiểm duyệt lỗi cú pháp (CI)...'
                sh 'npm run test'
            }
        }
        
        stage('Build Docker Image') {
            steps {
                echo 'Bắt đầu đóng gói Web App (Packaging)...'
                // Khởi tạo Docker Image từ source code
                sh 'docker build -t kafka-webapp -f Dockerfile-webapp .'
            }
        }
        
        stage('Deploy (CD)') {
            steps {
                echo 'Đang triển khai lên hệ thống khách hàng...'
                // Khởi động lại mỗi container webapp mang code mới
                sh 'docker compose -f /app/docker-compose.yml up -d webapp'
            }
        }
    }
}
