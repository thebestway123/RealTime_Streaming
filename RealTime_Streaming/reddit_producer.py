import os
import praw
from kafka import KafkaProducer # <--- Lớp này phải được import trước!
import json
from datetime import datetime
import os # <--- Thêm import OS
# ...
KAFKA_SERVER = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9093')

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
print(f"Đang kết nối tới Kafka server: {KAFKA_SERVER}")

# Cấu hình Reddit API
reddit = praw.Reddit(
    client_id="pKUivT1h4muFVVCOx87wPg",
    client_secret="egTzE3UdvuIFAA2BavA-MmT7RVKSeQ",
    user_agent="YOUR_APP_NAME/1.0"
)

def stream_reddit_posts(keyword, subreddit_name='all'):
    """
    Stream posts và comments real-time từ Reddit
    
    Args:
        keyword: Từ khóa cần theo dõi
        subreddit_name: Tên subreddit (mặc định 'all' cho toàn Reddit)
    """
    subreddit = reddit.subreddit(subreddit_name)
    
    print(f"Đang theo dõi posts về '{keyword}' trong r/{subreddit_name}...")
    
    # Stream submissions (posts)
    for submission in subreddit.stream.submissions(skip_existing=True):
        if keyword.lower() in submission.title.lower() or keyword.lower() in submission.selftext.lower():
            data = {
                'type': 'post',
                'id': submission.id,
                'title': submission.title,
                'text': submission.selftext,
                'author': str(submission.author),
                'score': submission.score,
                'url': submission.url,
                'created_utc': submission.created_utc,
                'num_comments': submission.num_comments,
                'subreddit': str(submission.subreddit),
                'timestamp': datetime.now().isoformat()
            }
            
            # Gửi vào Kafka
            producer.send('reddit-posts', value=data)
            print(f"✓ Post mới: {submission.title[:50]}...")

def stream_reddit_comments(keyword, subreddit_name='all'):
    """
    Stream comments real-time từ Reddit
    """
    subreddit = reddit.subreddit(subreddit_name)
    
    print(f"Đang theo dõi comments về '{keyword}' trong r/{subreddit_name}...")
    
    for comment in subreddit.stream.comments(skip_existing=True):
        if keyword.lower() in comment.body.lower():
            data = {
                'type': 'comment',
                'id': comment.id,
                'text': comment.body,
                'author': str(comment.author),
                'score': comment.score,
                'post_id': comment.submission.id,
                'post_title': comment.submission.title,
                'created_utc': comment.created_utc,
                'subreddit': str(comment.subreddit),
                'timestamp': datetime.now().isoformat()
            }
            
            # Gửi vào Kafka
            producer.send('reddit-comments', value=data)
            print(f"✓ Comment mới: {comment.body[:50]}...")

def stream_multiple_keywords(keywords, subreddit_name='all'):
    """
    Stream với nhiều từ khóa
    """
    subreddit = reddit.subreddit(subreddit_name)
    
    print(f"Đang theo dõi: {', '.join(keywords)} trong r/{subreddit_name}...")
    
    for submission in subreddit.stream.submissions(skip_existing=True):
        for keyword in keywords:
            if keyword.lower() in submission.title.lower() or keyword.lower() in submission.selftext.lower():
                data = {
                    'type': 'post',
                    'keyword': keyword,
                    'id': submission.id,
                    'title': submission.title,
                    'text': submission.selftext,
                    'author': str(submission.author),
                    'score': submission.score,
                    'created_utc': submission.created_utc,
                    'subreddit': str(submission.subreddit),
                    'timestamp': datetime.now().isoformat()
                }
                
                producer.send('reddit-stream', value=data)
                print(f"✓ [{keyword}] {submission.title[:40]}...")
                break

# Sử dụng
if __name__ == "__main__":
    try:
        # Option 1: Stream một từ khóa
        # stream_reddit_posts("bitcoin", "cryptocurrency")
        
        # Option 2: Stream comments
        # stream_reddit_comments("bitcoin", "cryptocurrency")
        
        # Option 3: Stream nhiều từ khóa
        keywords = ["bitcoin", "ethereum", "crypto"]
        stream_multiple_keywords(keywords, "all")
        
    except KeyboardInterrupt:
        print("\nĐã dừng stream")
        producer.close()
    except Exception as e:
        print(f"Lỗi: {e}")
        producer.close()