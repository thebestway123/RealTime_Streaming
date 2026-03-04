from kafka import KafkaConsumer
import json
from datetime import datetime

class RedditStreamConsumer:
    def __init__(self, topics, bootstrap_servers=['localhost:9093']):
        self.consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='reddit-sentiment-group'
        )
    
    def consume_and_process(self, callback=None):
        """
        Nhận và xử lý messages từ Kafka
        
        Args:
            callback: Hàm callback để xử lý từng message
        """
        print("Đang lắng nghe Kafka stream...")
        
        try:
            for message in self.consumer:
                data = message.value
                topic = message.topic
                
                print(f"\n{'='*60}")
                print(f"Topic: {topic}")
                print(f"Type: {data.get('type')}")
                print(f"Time: {data.get('timestamp')}")
                
                if data.get('type') == 'post':
                    print(f"Title: {data.get('title')}")
                    print(f"Text: {data.get('text', '')[:100]}...")
                    print(f"Author: {data.get('author')}")
                    print(f"Score: {data.get('score')}")
                    print(f"Subreddit: r/{data.get('subreddit')}")
                
                elif data.get('type') == 'comment':
                    print(f"Comment: {data.get('text', '')[:100]}...")
                    print(f"Author: {data.get('author')}")
                    print(f"Score: {data.get('score')}")
                
                # Gọi callback function nếu có
                if callback:
                    callback(data)
                
        except KeyboardInterrupt:
            print("\n\nĐã dừng consumer")
        finally:
            self.consumer.close()

# Ví dụ callback function để xử lý sentiment
def process_sentiment(data):
    """
    Xử lý phân tích cảm xúc cho dữ liệu
    """
    # TODO: Thêm logic phân tích sentiment ở đây
    # Ví dụ: sử dụng TextBlob, VADER, hoặc model ML
    pass

# Sử dụng
if __name__ == "__main__":
    # Lắng nghe nhiều topics
    topics = ['reddit-posts', 'reddit-comments', 'reddit-stream']
    
    consumer = RedditStreamConsumer(topics)
    consumer.consume_and_process(callback=process_sentiment)