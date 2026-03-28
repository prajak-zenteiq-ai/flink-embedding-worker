from pymongo import MongoClient
from bson import ObjectId
import random
from datetime import datetime, timezone

# --- Diverse Data Pools ---
DEGREES = ["B.Tech", "M.Tech", "B.Sc", "M.Sc", "MBA", "Ph.D", "B.E.", "M.E.", "BCA", "MCA"]
FIELDS = ["Computer Science", "AI & Machine Learning", "Data Science", "Electronics", "Mathematics",
          "Information Technology", "Mechanical Engineering", "Physics", "Statistics", "Bioinformatics"]
EDU_DESCS = [
    "Graduated with distinction. Published research paper.",
    "Dean's List. Led 3 technical projects.",
    "Specialization in distributed systems. Gold medalist.",
    "Thesis on real-time data processing. GPA 3.9/4.0.",
    "Focused on NLP and computer vision. Teaching assistant.",
    "Active in hackathons. Won Smart India Hackathon 2022.",
]

COMPANY_NAMES = ["Google","Microsoft","Amazon","Meta","Netflix","Uber","Stripe","Flipkart","Paytm",
                 "Infosys","TCS","Wipro","Adobe","Oracle","SAP","Freshworks","Razorpay","Zerodha",
                 "Swiggy","Zomato","PhonePe","Dream11","CRED","upGrad","Notion","Figma"]

POSITIONS = ["Software Engineer","Senior Engineer","Staff Engineer","Tech Lead","Engineering Manager",
             "Data Scientist","ML Engineer","DevOps Engineer","Product Manager","Solutions Architect",
             "Principal Engineer","VP Engineering","SDE-II","Platform Engineer","Backend Lead"]

EXP_DESCS = [
    "Built microservices handling 1M+ RPS. Led team of 5.",
    "Designed data pipeline processing 10TB/day with Kafka and Flink.",
    "Implemented recommendation engine improving CTR by 23%.",
    "Migrated monolith to Kubernetes. Reduced deployment time by 80%.",
    "Developed real-time fraud detection system using Apache Flink.",
    "Created ML pipeline for content moderation. 99.7% accuracy.",
    "Architected event-driven system processing 500K events/sec.",
    "Led mobile team shipping 3 apps with 10M+ downloads.",
]

SKILLS_POOL = ["Python","Java","Go","Rust","TypeScript","Scala","C++","Kotlin",
               "Kafka","Flink","Spark","Airflow","Redis","PostgreSQL","MongoDB","Cassandra",
               "AWS","GCP","Azure","Docker","Kubernetes","Terraform","GraphQL","gRPC"]

PROJECT_NAMES = [
    "PrashnaAI","SmartPipeline","DataFlow Engine","RecommendX","AutoML Hub",
    "StreamProcessor","VectorSearch","ChatBot Framework","AnalyticsDash","MLOpsPlatform",
    "EventBridge","QueryOptimizer","GraphAPI","NotionClone","CodeReview Bot",
    "FraudShield","ContentMod AI","SearchEngine v2","RealTimeTracker","CloudMonitor"
]

PROJECT_DESCS = [
    "LLM-powered question answering tool with RAG architecture.",
    "Real-time data pipeline using Apache Flink and Kafka.",
    "Distributed vector search engine with HNSW index.",
    "Recommendation system using collaborative filtering and deep learning.",
    "Auto-scaling ML training platform on Kubernetes.",
    "Event-driven microservices with saga pattern.",
    "Full-stack analytics dashboard with real-time charts.",
    "Multi-modal AI chatbot with vision capabilities.",
    "Automated code review tool using GPT-4 API.",
    "Cloud infrastructure monitoring with custom alerting.",
]

PROJECT_TECHS = [
    ["React","FastAPI","LangChain","Pinecone"],
    ["Apache Flink","Kafka","Python","Docker"],
    ["Milvus","gRPC","Go","Kubernetes"],
    ["PyTorch","TensorFlow","Redis","Flask"],
    ["Kubernetes","Helm","ArgoCD","Prometheus"],
    ["Node.js","RabbitMQ","PostgreSQL","Docker"],
    ["Next.js","D3.js","WebSocket","MongoDB"],
    ["OpenAI API","Streamlit","ChromaDB","Python"],
    ["GitHub API","GPT-4","React","Supabase"],
    ["Grafana","InfluxDB","Terraform","AWS Lambda"],
]

HEADINGS = [
    "AI Engineer","Full Stack Dev","Backend Specialist","ML Researcher","Cloud Architect",
    "Data Engineer","DevOps Lead","Platform Engineer","Tech Lead","Open Source Contributor",
    "SDE @ FAANG","Startup Founder","Freelance Developer","Security Engineer","iOS Developer"
]

ABOUTS = [
    "Passionate about building scalable distributed systems.",
    "Love open source. Contributed to Apache Kafka and Flink.",
    "Building the future of AI-powered applications.",
    "10+ years in software. Expert in real-time data processing.",
    "Ex-Google. Now building my own startup in EdTech.",
    "Obsessed with performance optimization and system design.",
    "Full stack developer who loves clean code and good UX.",
    "Data scientist turned ML engineer. Love Kaggle competitions.",
    "Building developer tools that make life easier.",
    "Distributed systems enthusiast. Love solving hard problems.",
]

LOCATIONS = [
    "Bangalore, India","Mumbai, India","Delhi, India","Hyderabad, India","Pune, India",
    "San Francisco, USA","New York, USA","Seattle, USA","Austin, USA","Chicago, USA",
    "London, UK","Berlin, Germany","Singapore","Toronto, Canada","Tokyo, Japan","Dubai, UAE"
]


def seed_mongo(n=1000, user_id_mappings=None):
    """
    Seed MongoDB with diverse user profiles.
    user_id_mappings: list of (actor_uuid, mongo_hex_id) from Postgres seeder
    """
    client = MongoClient("mongodb://admin:password@localhost:27017")
    db = client['user_db']
    
    # Clear old data
    db.users.drop()
    db.education.drop()
    db.experience.drop()
    db.projects.drop()
    
    print(f"🔄 Seeding MongoDB with {n} user profiles...")
    
    for i in range(n):
        # Use mapped Mongo ID if available, else generate
        if user_id_mappings and i < len(user_id_mappings):
            u_id = ObjectId(user_id_mappings[i][1])  # hex string from postgres
        else:
            u_id = ObjectId()
        
        # 1. Users Collection
        db.users.insert_one({
            "_id": u_id,
            "heading": random.choice(HEADINGS),
            "about": random.choice(ABOUTS),
            "location": random.choice(LOCATIONS),
            "updated_at": datetime.now(timezone.utc)
        })
        
        # 2. Education
        num_edu = random.randint(1, 3)
        for _ in range(num_edu):
            db.education.insert_one({
                "userId": u_id,
                "degree": random.choice(DEGREES),
                "field": random.choice(FIELDS),
                "description": random.choice(EDU_DESCS),
                "updated_at": datetime.now(timezone.utc)
            })
        
        # 3. Experience
        num_exp = random.randint(1, 4)
        for _ in range(num_exp):
            db.experience.insert_one({
                "user_id": u_id,
                "company": random.choice(COMPANY_NAMES),
                "position": random.choice(POSITIONS),
                "description": random.choice(EXP_DESCS),
                "skills": random.sample(SKILLS_POOL, random.randint(2, 5)),
                "updated_at": datetime.now(timezone.utc)
            })
        
        # 4. Projects
        num_proj = random.randint(0, 3)
        for j in range(num_proj):
            idx = random.randint(0, len(PROJECT_NAMES) - 1)
            db.projects.insert_one({
                "userId": u_id,
                "title": PROJECT_NAMES[idx],
                "description": PROJECT_DESCS[idx % len(PROJECT_DESCS)],
                "technologies": PROJECT_TECHS[idx % len(PROJECT_TECHS)],
                "updated_at": datetime.now(timezone.utc)
            })
        
        if (i + 1) % 200 == 0:
            print(f"  ... {i + 1}/{n} users seeded")
    
    # Verify
    user_count = db.users.count_documents({})
    edu_count = db.education.count_documents({})
    exp_count = db.experience.count_documents({})
    proj_count = db.projects.count_documents({})
    
    client.close()
    print(f"✅ MongoDB seeded: {user_count} users, {edu_count} education, {exp_count} experience, {proj_count} projects")
    return user_count

if __name__ == "__main__":
    seed_mongo()