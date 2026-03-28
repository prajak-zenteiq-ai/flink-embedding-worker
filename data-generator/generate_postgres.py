import psycopg2
import uuid
import random
import string

# --- Realistic Data Pools ---
FIRST_NAMES = ["Aarav","Vivaan","Aditya","Vihaan","Arjun","Sai","Reyansh","Ayaan","Krishna","Ishaan",
               "Ananya","Aadhya","Myra","Diya","Saanvi","Pari","Aanya","Sara","Navya","Riya",
               "Rahul","Priya","Amit","Neha","Vikram","Pooja","Rohan","Sneha","Karan","Meera",
               "James","Emily","Michael","Sarah","David","Jessica","John","Ashley","Robert","Megan"]

LAST_NAMES = ["Sharma","Verma","Patel","Kumar","Singh","Gupta","Mehta","Reddy","Jain","Shah",
              "Mishra","Kapoor","Malhotra","Bhat","Nair","Iyer","Rao","Das","Chatterjee","Roy",
              "Johnson","Williams","Brown","Jones","Garcia","Miller","Davis","Wilson","Taylor","Moore"]

HEADINGS = [
    "Senior Software Engineer","AI/ML Research Lead","Full Stack Developer","Data Scientist",
    "Product Designer","DevOps Lead","Cloud Architect","Backend Engineer","Mobile Developer",
    "CTO & Co-founder","Engineering Manager","Staff Engineer","Principal Architect",
    "Machine Learning Engineer","Platform Engineer","Security Architect","VP of Engineering",
    "Tech Lead","Solutions Architect","Blockchain Developer","QA Lead","SRE Manager",
    "Frontend Specialist","iOS Developer","Android Developer","Data Engineer","MLOps Engineer"
]

ABOUT_TEMPLATES = [
    "Passionate about building scalable systems with {tech1} and {tech2}. Love contributing to open source.",
    "Building the future of {domain} with cutting-edge {tech1}. Previously at {company}.",
    "{years}+ years in {domain}. Expert in {tech1}, {tech2}, and distributed systems.",
    "Helping teams ship faster with {tech1}. Speaker at {conf}. Open source contributor.",
    "Founder & CTO building {domain} products. Stanford CS '18. Love {tech1} and {tech2}.",
    "Research scientist focused on {domain}. Published {pubs} papers. Expert in {tech1}.",
]

TECHS = ["Python","Kafka","Flink","Spark","TensorFlow","PyTorch","Kubernetes","Docker","Go","Rust",
         "React","Node.js","GraphQL","Redis","PostgreSQL","MongoDB","AWS","GCP","Azure","MLflow"]

DOMAINS = ["AI/ML","Fintech","HealthTech","EdTech","E-commerce","Cloud Infrastructure","Cybersecurity",
           "Real-time Analytics","Data Engineering","Recommendation Systems"]

COMPANIES = ["Google","Meta","Amazon","Microsoft","Netflix","Uber","Stripe","Airbnb","Coinbase","Notion","Figma"]
CONFS = ["PyCon","KubeCon","Flink Forward","ApacheCon","re:Invent","GopherCon","ReactConf"]

CITIES = ["Bangalore","Mumbai","Delhi","Hyderabad","Pune","Chennai","Kolkata","Ahmedabad",
          "San Francisco","New York","London","Berlin","Singapore","Toronto","Tokyo","Dubai"]

COUNTRIES = ["India","USA","UK","Germany","Singapore","Canada","Japan","UAE"]

ENTITY_NAMES = [
    "TechCorp Solutions","DataStream AI","CloudNine Systems","QuantumBits Labs","NeuralNet Inc",
    "ByteCraft Technologies","Infra Logic","CodeWave Studios","SmartGrid Analytics","FlowState AI",
    "Digital Horizons","CyberShield Security","Pixel Perfect Design","Agile Dynamics","Scale Infinity",
    "Rapid Deploy","MindSpark AI","TurboCode Labs","FusionStack","EdgeCompute Corp"
]

def random_about():
    template = random.choice(ABOUT_TEMPLATES)
    return template.format(
        tech1=random.choice(TECHS), tech2=random.choice(TECHS),
        domain=random.choice(DOMAINS), company=random.choice(COMPANIES),
        conf=random.choice(CONFS), years=random.randint(3, 15),
        pubs=random.randint(5, 30)
    )

def random_name():
    return f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"

def random_mongo_id():
    return ''.join(random.choices('abcdef0123456789', k=24))

def seed_postgres(n=1500):
    """Seed Postgres with actors: 1000 USERs + 500 ENTITYs"""
    conn = psycopg2.connect("host=localhost dbname=actor_db user=admin password=password")
    cur = conn.cursor()

    # Create table if not exists
    cur.execute("""
        CREATE TABLE IF NOT EXISTS actors (
            uuid VARCHAR(36) PRIMARY KEY,
            type VARCHAR(10) NOT NULL,
            user_id VARCHAR(24),
            entity_id VARCHAR(36),
            display_name TEXT,
            about TEXT,
            heading TEXT,
            location TEXT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()

    # Safely add updated_at column if it was missing in an older run        
    cur.execute("""
        ALTER TABLE actors
        ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    """)
    conn.commit()

    # Clear old data
    cur.execute("TRUNCATE TABLE actors")
    conn.commit()

    user_count = int(n * 0.70)  # 70% users
    entity_count = n - user_count  # 30% entities

    user_ids_for_mongo = []  # Store user_ids to sync with MongoDB

    print(f"🔄 Seeding {n} actors ({user_count} USERs, {entity_count} ENTITYs)...")
    
    for i in range(n):
        actor_uuid = str(uuid.uuid4())
        city = random.choice(CITIES)
        country = random.choice(COUNTRIES)
        
        if i < user_count:
            # USER type - links to MongoDB
            actor_type = 'USER'
            mongo_id = random_mongo_id()
            entity_id = None
            display_name = random_name()
            heading = random.choice(HEADINGS)
            about = random_about()
            user_ids_for_mongo.append((actor_uuid, mongo_id))
        else:
            # ENTITY type - self-contained in Postgres
            actor_type = 'ENTITY'
            mongo_id = None
            entity_id = str(uuid.uuid4())
            display_name = random.choice(ENTITY_NAMES) + f" #{i - user_count + 1}"
            heading = f"Leading {random.choice(DOMAINS)} company"
            about = f"Enterprise {random.choice(DOMAINS)} solutions. {random.randint(50, 5000)}+ employees worldwide."
        
        cur.execute("""
            INSERT INTO actors (uuid, type, user_id, entity_id, display_name, about, heading, location, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
        """, (actor_uuid, actor_type, mongo_id, entity_id, display_name, about, heading, f"{city}, {country}"))

    conn.commit()
    
    # Verify
    cur.execute("SELECT COUNT(*) FROM actors")
    total = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM actors WHERE type='USER'")
    users = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM actors WHERE type='ENTITY'")
    entities = cur.fetchone()[0]
    
    cur.close()
    conn.close()
    
    print(f"✅ Postgres seeded: {total} actors ({users} USERs, {entities} ENTITYs)")
    return user_ids_for_mongo

if __name__ == "__main__":
    seed_postgres()