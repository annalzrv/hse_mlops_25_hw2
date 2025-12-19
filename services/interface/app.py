import streamlit as st
import pandas as pd
from kafka import KafkaProducer
import json
import time
import os
import uuid
import psycopg2
import plotly.express as px
import plotly.graph_objects as go

# ═══════════════════════════════════════════════════════════════
# КОНФИГУРАЦИЯ
# ═══════════════════════════════════════════════════════════════

# Kafka
KAFKA_CONFIG = {
    "bootstrap_servers": os.getenv("KAFKA_BROKERS", "kafka:9092"),
    "topic": os.getenv("KAFKA_TOPIC", "transactions")
}

# PostgreSQL
POSTGRES_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
    "user": os.getenv("POSTGRES_USER", "mlops"),
    "password": os.getenv("POSTGRES_PASSWORD", "mlops123"),
    "database": os.getenv("POSTGRES_DB", "fraud_detection")
}

# ═══════════════════════════════════════════════════════════════
# ФУНКЦИИ ДЛЯ РАБОТЫ С KAFKA
# ═══════════════════════════════════════════════════════════════

def load_file(uploaded_file):
    """Загрузка CSV файла в DataFrame"""
    try:
        return pd.read_csv(uploaded_file)
    except Exception as e:
        st.error(f"Ошибка загрузки файла: {str(e)}")
        return None

def send_to_kafka(df, topic, bootstrap_servers):
    """Отправка данных в Kafka с уникальным ID транзакции"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            security_protocol="PLAINTEXT"
        )
        
        # Генерация уникальных ID для всех транзакций
        df['transaction_id'] = [str(uuid.uuid4()) for _ in range(len(df))]
        
        progress_bar = st.progress(0)
        total_rows = len(df)
        
        for idx, row in df.iterrows():
            # Отправляем данные вместе с ID
            producer.send(
                topic, 
                value={
                    "transaction_id": row['transaction_id'],
                    "data": row.drop('transaction_id').to_dict()
                }
            )
            progress_bar.progress((idx + 1) / total_rows)
            time.sleep(0.01)
            
        producer.flush()
     
        return True
    except Exception as e:
        st.error(f"Ошибка отправки данных: {str(e)}")
        return False

# ═══════════════════════════════════════════════════════════════
# ФУНКЦИИ ДЛЯ РАБОТЫ С POSTGRESQL
# ═══════════════════════════════════════════════════════════════

def get_postgres_connection():
    """Создать подключение к PostgreSQL"""
    try:
        return psycopg2.connect(
            host=POSTGRES_CONFIG["host"],
            port=POSTGRES_CONFIG["port"],
            user=POSTGRES_CONFIG["user"],
            password=POSTGRES_CONFIG["password"],
            database=POSTGRES_CONFIG["database"]
        )
    except Exception as e:
        st.error(f"Ошибка подключения к PostgreSQL: {str(e)}")
        return None

def get_stats() -> dict:
    """Получить все статистики одним запросом"""
    conn = get_postgres_connection()
    if conn is None:
        return {"total": 0, "frauds": 0, "avg_score": 0, "max_score": 0}
    
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT 
                    COUNT(*) as total,
                    COALESCE(SUM(fraud_flag), 0) as frauds,
                    COALESCE(AVG(score), 0) as avg_score,
                    COALESCE(MAX(score), 0) as max_score
                FROM scoring_results
            """)
            result = cur.fetchone()
            return {
                "total": result[0] or 0,
                "frauds": int(result[1] or 0),
                "avg_score": float(result[2] or 0),
                "max_score": float(result[3] or 0)
            }
    except Exception as e:
        return {"total": 0, "frauds": 0, "avg_score": 0, "max_score": 0}
    finally:
        conn.close()

def get_last_frauds(limit: int = 10) -> pd.DataFrame:
    """Получить последние N фродовых транзакций (fraud_flag = 1)"""
    conn = get_postgres_connection()
    if conn is None:
        return pd.DataFrame()
    
    try:
        query = """
            SELECT transaction_id, score, fraud_flag, created_at
            FROM scoring_results
            WHERE fraud_flag = 1
            ORDER BY created_at DESC
            LIMIT %s
        """
        df = pd.read_sql_query(query, conn, params=(limit,))
        return df
    except Exception as e:
        st.error(f"Ошибка запроса к БД: {str(e)}")
        return pd.DataFrame()
    finally:
        conn.close()

def get_last_scores(limit: int = 100) -> pd.DataFrame:
    """Получить последние N скоров для гистограммы"""
    conn = get_postgres_connection()
    if conn is None:
        return pd.DataFrame()
    
    try:
        query = """
            SELECT score
            FROM scoring_results
            ORDER BY created_at DESC
            LIMIT %s
        """
        df = pd.read_sql_query(query, conn, params=(limit,))
        return df
    except Exception as e:
        st.error(f"Ошибка запроса к БД: {str(e)}")
        return pd.DataFrame()
    finally:
        conn.close()

def get_total_count() -> int:
    """Получить общее количество записей в БД"""
    conn = get_postgres_connection()
    if conn is None:
        return 0
    
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM scoring_results")
            result = cur.fetchone()
            return result[0] if result else 0
    except Exception as e:
        return 0
    finally:
        conn.close()

# ═══════════════════════════════════════════════════════════════
# ИНТЕРФЕЙС STREAMLIT
# ═══════════════════════════════════════════════════════════════

# Настройка страницы
st.set_page_config(
    page_title="Fraud Detection System",
    page_icon="🔍",
    layout="wide"
)

# Кастомный CSS для красивых карточек
st.markdown("""
<style>
    .metric-card {
        background: linear-gradient(135deg, #1e1e2e 0%, #2d2d44 100%);
        border-radius: 16px;
        padding: 20px;
        text-align: center;
        border: 1px solid #3d3d5c;
        box-shadow: 0 4px 15px rgba(0, 0, 0, 0.3);
    }
    .metric-card-fraud {
        background: linear-gradient(135deg, #4a1a1a 0%, #6b2d2d 100%);
        border: 1px solid #8b3d3d;
    }
    .metric-card-success {
        background: linear-gradient(135deg, #1a4a2e 0%, #2d6b4a 100%);
        border: 1px solid #3d8b5c;
    }
    .metric-value {
        font-size: 42px;
        font-weight: bold;
        color: #ffffff;
        margin: 10px 0;
    }
    .metric-label {
        font-size: 14px;
        color: #a0a0b0;
        text-transform: uppercase;
        letter-spacing: 1px;
    }
    .metric-icon {
        font-size: 32px;
        margin-bottom: 5px;
    }
</style>
""", unsafe_allow_html=True)

# Заголовок
st.title("🔍 Система обнаружения фрода")

# Инициализация состояния
if "uploaded_files" not in st.session_state:
    st.session_state.uploaded_files = {}

# Создаём две вкладки
tab1, tab2 = st.tabs(["📤 Отправка данных", "📊 Результаты скоринга"])

# ═══════════════════════════════════════════════════════════════
# ВКЛАДКА 1: Отправка данных в Kafka
# ═══════════════════════════════════════════════════════════════
with tab1:
    st.header("Загрузка транзакций")
    
    # Блок загрузки файлов
    uploaded_file = st.file_uploader(
        "Загрузите CSV файл с транзакциями",
        type=["csv"],
        key="file_uploader"
    )

    if uploaded_file and uploaded_file.name not in st.session_state.uploaded_files:
        # Добавляем файл в состояние
        st.session_state.uploaded_files[uploaded_file.name] = {
            "status": "Загружен",
            "df": load_file(uploaded_file)
        }
        st.success(f"Файл {uploaded_file.name} успешно загружен!")

    # Список загруженных файлов
    if st.session_state.uploaded_files:
        st.subheader("🗂 Загруженные файлы")
        
        for file_name, file_data in st.session_state.uploaded_files.items():
            cols = st.columns([4, 2, 2])
            
            with cols[0]:
                st.markdown(f"**Файл:** `{file_name}`")
                st.markdown(f"**Статус:** `{file_data['status']}`")
            
            with cols[2]:
                if st.button(f"Отправить", key=f"send_{file_name}"):
                    if file_data["df"] is not None:
                        with st.spinner("Отправка в Kafka..."):
                            success = send_to_kafka(
                                file_data["df"],
                                KAFKA_CONFIG["topic"],
                                KAFKA_CONFIG["bootstrap_servers"]
                            )
                            if success:
                                st.session_state.uploaded_files[file_name]["status"] = "Отправлен ✅"
                                st.rerun()
                    else:
                        st.error("Файл не содержит данных")

# ═══════════════════════════════════════════════════════════════
# ВКЛАДКА 2: Результаты скоринга
# ═══════════════════════════════════════════════════════════════
with tab2:
    st.header("Результаты скоринга из PostgreSQL")
    
    # Кнопка обновления данных
    if st.button("🔄 Обновить данные", type="primary"):
        st.session_state.show_results = True
        st.rerun()
    
    # Показываем результаты если нажали кнопку
    if st.session_state.get("show_results", False):
        
        # Получаем все статистики
        stats = get_stats()
        total = stats["total"]
        frauds = stats["frauds"]
        avg_score = stats["avg_score"]
        
        if total == 0:
            st.warning("⏳ Пока нет данных в базе. Отправьте транзакции и подождите обработки.")
        else:
            # ═══════════════════════════════════════════════════════════
            # КРАСИВЫЕ КАРТОЧКИ СО СЧЁТЧИКАМИ
            # ═══════════════════════════════════════════════════════════
            st.subheader("📈 Ключевые метрики")
            
            fraud_rate = (frauds / total * 100) if total > 0 else 0
            legit = total - frauds
            
            col1, col2, col3, col4 = st.columns(4)
            
            with col1:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-icon">📊</div>
                    <div class="metric-label">Всего транзакций</div>
                    <div class="metric-value">{total:,}</div>
                </div>
                """, unsafe_allow_html=True)
            
            with col2:
                st.markdown(f"""
                <div class="metric-card metric-card-fraud">
                    <div class="metric-icon">🚨</div>
                    <div class="metric-label">Фродов обнаружено</div>
                    <div class="metric-value">{frauds}</div>
                </div>
                """, unsafe_allow_html=True)
            
            with col3:
                st.markdown(f"""
                <div class="metric-card metric-card-success">
                    <div class="metric-icon">✅</div>
                    <div class="metric-label">Легитимных</div>
                    <div class="metric-value">{legit:,}</div>
                </div>
                """, unsafe_allow_html=True)
            
            with col4:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-icon">📉</div>
                    <div class="metric-label">Fraud Rate</div>
                    <div class="metric-value">{fraud_rate:.2f}%</div>
                </div>
                """, unsafe_allow_html=True)
            
            st.markdown("<br>", unsafe_allow_html=True)
            
            # ═══════════════════════════════════════════════════════════
            # ГРАФИКИ В ДВЕ КОЛОНКИ
            # ═══════════════════════════════════════════════════════════
            col_left, col_right = st.columns(2)
            
            # ─────────────────────────────────────────────────────────
            # PIE CHART: Фрод vs Легитимные
            # ─────────────────────────────────────────────────────────
            with col_left:
                st.subheader("🥧 Соотношение транзакций")
                
                pie_data = pd.DataFrame({
                    'Категория': ['Легитимные', 'Фрод'],
                    'Количество': [legit, frauds]
                })
                
                fig_pie = px.pie(
                    pie_data,
                    values='Количество',
                    names='Категория',
                    color='Категория',
                    color_discrete_map={
                        'Легитимные': '#4CAF50',
                        'Фрод': '#F44336'
                    },
                    hole=0.4  # Делаем donut chart
                )
                
                fig_pie.update_traces(
                    textposition='inside',
                    textinfo='percent+value',
                    textfont_size=14
                )
                
                fig_pie.update_layout(
                    showlegend=True,
                    legend=dict(orientation="h", yanchor="bottom", y=-0.2, xanchor="center", x=0.5),
                    margin=dict(t=20, b=20, l=20, r=20),
                    height=350
                )
                
                st.plotly_chart(fig_pie, use_container_width=True)
            
            # ─────────────────────────────────────────────────────────
            # ГИСТОГРАММА СКОРОВ
            # ─────────────────────────────────────────────────────────
            with col_right:
                st.subheader("📊 Распределение скоров")
                st.caption("Последние 100 транзакций")
                
                scores_df = get_last_scores(100)
                
                if scores_df.empty:
                    st.info("Нет данных для построения гистограммы")
                else:
                    fig_hist = px.histogram(
                        scores_df,
                        x='score',
                        nbins=20,
                        labels={'score': 'Скор (вероятность фрода)', 'count': 'Количество'},
                        color_discrete_sequence=['#FF6B6B']
                    )
                    
                    # Добавляем вертикальную линию порога
                    fig_hist.add_vline(
                        x=0.98, 
                        line_dash="dash", 
                        line_color="red",
                        annotation_text="Порог (0.98)"
                    )
                    
                    fig_hist.update_layout(
                        showlegend=False,
                        xaxis_range=[0, 1],
                        bargap=0.1,
                        height=350,
                        margin=dict(t=20, b=40, l=40, r=20)
                    )
                    
                    st.plotly_chart(fig_hist, use_container_width=True)
            
            st.divider()
            
            # ═══════════════════════════════════════════════════════════
            # ТАБЛИЦА ПОСЛЕДНИХ ФРОДОВ
            # ═══════════════════════════════════════════════════════════
            st.subheader("🚨 Последние 10 фродовых транзакций")
            st.caption("Транзакции с fraud_flag = 1")
            
            frauds_df = get_last_frauds(10)
            
            if frauds_df.empty:
                st.info("🎉 Фродовых транзакций не обнаружено!")
            else:
                # Форматируем для отображения
                display_df = frauds_df.copy()
                display_df['score'] = display_df['score'].apply(lambda x: f"{x:.4f}")
                display_df['created_at'] = pd.to_datetime(display_df['created_at']).dt.strftime('%Y-%m-%d %H:%M:%S')
                display_df.columns = ['ID транзакции', 'Скор', 'Флаг фрода', 'Время']
                
                st.dataframe(
                    display_df,
                    use_container_width=True,
                    hide_index=True
                )
            
            # ─────────────────────────────────────────────────────────
            # Дополнительная статистика
            # ─────────────────────────────────────────────────────────
            with st.expander("📋 Подробная статистика по скорам"):
                if not scores_df.empty:
                    stat_col1, stat_col2, stat_col3, stat_col4 = st.columns(4)
                    with stat_col1:
                        st.metric("Минимум", f"{scores_df['score'].min():.4f}")
                    with stat_col2:
                        st.metric("Максимум", f"{scores_df['score'].max():.4f}")
                    with stat_col3:
                        st.metric("Среднее", f"{scores_df['score'].mean():.4f}")
                    with stat_col4:
                        st.metric("Медиана", f"{scores_df['score'].median():.4f}")

# ═══════════════════════════════════════════════════════════════
# FOOTER
# ═══════════════════════════════════════════════════════════════
st.divider()
st.caption("MLOps HW2 | Real-time Fraud Detection System | HSE 2025")
