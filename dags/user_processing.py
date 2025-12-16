from airflow.sdk import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk.bases.sensor import PokeReturnValue
# from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# def _extract_user(ti):
#     # fake_user = ti.xcom_pull(task_ids='is_api_available')
#     # print(fake_user)

#     # for testing 
#     import requests
#     response = requests.get("https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json")
#     fake_user = response.json()

#     return {
#         "id": fake_user["id"],
#         "firstname": fake_user["personalInfo"]["firstName"],
#         "lastname": fake_user["personalInfo"]["lastName"],
#         "email": fake_user["personalInfo"]["email"]
#     }

@dag
def user_processing():
    
    create_table = SQLExecuteQueryOperator(
        task_id='create_table',
        conn_id='postgres',
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            firstname VARCHAR(255),
            lastname VARCHAR(255),
            email VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
    )


    @task.sensor(poke_interval=30, timeout=300)
    def is_api_available() -> PokeReturnValue:
        import requests
        response = requests.get("https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json")
        print(response.status_code)
        if response.status_code == 200:
            condition=True
            fake_user = response.json()
        else:
            condition=False
            fake_user = None
        return PokeReturnValue(is_done=condition, xcom_value=fake_user)
    

    @task
    def extract_user(fake_user):
        return {
            # "id": fake_user["id"],
            "firstname": fake_user["personalInfo"]["firstName"],
            "lastname": fake_user["personalInfo"]["lastName"],
            "email": fake_user["personalInfo"]["email"]
        }


    @task
    def process_user(user_info):
        import csv, os
        from datetime import datetime
        
        user_info['created_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        print(f"Processing user: {user_info['firstname']} {user_info['lastname']} with email {user_info['email']}")
        csv_path = '/tmp/user_info.csv'
        # file_exists = os.path.exists(csv_path)

        with open(csv_path, 'w', newline='') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=user_info.keys())
            # if not file_exists:
            writer.writeheader()
            writer.writerow(user_info)

        print(f"User saved to {csv_path}")
        


    @task
    def store_user():
        import os
        hook = PostgresHook(postgres_conn_id='postgres')
        hook.copy_expert(
            sql="COPY users FROM STDIN WITH CSV HEADER",
            filename='/tmp/user_info.csv'
        )


    # Defining task dependencies using bitshift operators
    process_user(extract_user(create_table >> is_api_available())) >> store_user()

    # one way of defining a PythonOperator
    # extract_user = PythonOperator(
    #     task_id='extract_user',
    #     python_callable=_extract_user
    # )


user_processing()
