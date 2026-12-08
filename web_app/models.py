# -*- coding: utf-8 -*-
import os
from keplergl import KeplerGl
from sqlalchemy import select, distinct
from sqlalchemy.orm import sessionmaker
from configs.config import dbmapconfig, configurations, logging
from db_connections import Connectdb, database_name, table_connection, User_france2017, User_france2022, session_scope

logging.info(f'DATABSE is {database_name}')


current_directory = os.path.dirname(__file__)
path_abstentions_france2017 = f'{current_directory}/processed/csv_files/france_2017/abstentions.csv'
path_paris_france2017 = f'{current_directory}/processed/csv_files/france_2017/geo_paris.csv'
path_abstentions_france2022 = f'{current_directory}/processed/csv_files/france_2022/abstentions.csv'
path_paris_france2022 = f'{current_directory}/processed/csv_files/france_2022/no_data.csv'


class Table_queries(Connectdb):
	def __init__(self, table_connection, france_metropole_static_html):
		super().__init__(database_name=database_name, table_connection=table_connection)
		self.static_francemetropole = france_metropole_static_html
		self.table_connection = table_connection
		conn_orm, self.db, _ = self.connect_orm()
		conn_orm.close()
		self.Session = sessionmaker(autocommit=False, autoflush=False, bind=self.db)

	def create_dict_for_map(self, list_data, columns):
		data_indices = list(range(len(list_data)))
		column_label_for_map = [col.replace('_', ' ') for col in columns]
		dict_data = {'index': data_indices, 'columns': column_label_for_map, 'data': list_data}
		return dict_data

	def departements_map(self, *args):
		logging.info(f'INSIDE write_html args is {args}')
		zones = [f'Département entier ({str(dep_code)})' for dep_code in args]
		map_to_go = self.generate_kepler_map(zones)
		return map_to_go


class Queries_france2017(Table_queries):
	def __init__(self, table_connection, france_metropole_static_html):
		super().__init__(table_connection=table_connection, france_metropole_static_html=france_metropole_static_html)
		self.user = User_france2017
		self.table_name = 'france_pres_2017'
		self.define_mapper_france()

	def query_francemetropole(self):
		call_col = [
			'longitude',
			'latitude',
			'Libellé_du_département',
			'Libellé_de_la_commune',
			'Pourcentage_Abstentions',
			'Inscrits',
			'Abstentions',
			'Adresse_complète',
		]
		ref_to_cols = [User_france2017.__dict__[key] for key in call_col]
		iter_stm = select(*ref_to_cols)
		with session_scope(self.Session) as session:
			data = session.execute(iter_stm).all()
		list_data = [list(row) for row in data]
		dict_data = self.create_dict_for_map(list_data, call_col)
		res = KeplerGl(height=500, data={"data_1": dict_data}, config=dbmapconfig)
		return res

	def query_all_departements(self):
		def dep_val(denomination):
			code_dep = denomination.strip(')').split('(')[-1][-2:]
			return code_dep

		def int_dep_val(denomination):
			code_dep = int(denomination.strip(')').split('(')[-1][-2:])
			return code_dep

		with session_scope(self.Session) as session:
			query_denomination_complete = session.query(distinct(User_france2017.dénomination_complète)).all()
		query_denomination_complete = [row for row in query_denomination_complete if row[0] is not None]
		logging.info(f'RAW query DISTINCT denomination complete IS {query_denomination_complete}')
		all_departements = [row[0].strip(' ') for row in query_denomination_complete]
		logging.info(f'LIST all_departements is {all_departements}')
		metropole = [dep for dep in all_departements if dep_val(dep).isdigit()]
		logging.info(f'LIST metropole is {metropole}')
		corse = [dep for dep in all_departements if dep not in metropole]
		logging.info(f'LIST corse is {corse}')

		metropole.sort(key=int_dep_val)
		logging.info(f'AFTER sort LIST metropole is {metropole}')
		return metropole

	def query_liste_communes(self, departements)-> dict:
		# create dictionary with all communes for entered departements
		resu = {}
		with session_scope(self.Session) as session:
			for i in departements:
				dep = i.strip(' ').split(' ')
				query = session.query(User_france2017.Libellé_de_la_commune).filter(
					User_france2017.dénomination_complète == f"{i}"
				).distinct()  # Beware of f"{i} " with trailing space
				communes = [row[0] for row in query.all()]
				communes.sort()
				communes = [name + ' ' + dep[1] for name in communes]
				communes.insert(0, "Département entier {}".format(dep[1]))
				resu[i] = communes
		return resu

	def generate_kepler_map(self, communes_liste):
		deps_communes = list()
		call_col = [
			'longitude',
			'latitude',
			'Libellé_du_département',
			'Libellé_de_la_commune',
			'Pourcentage_Abstentions',
			'Inscrits',
			'Abstentions',
			'Adresse_complète',
		]
		ref_to_cols = [User_france2017.__dict__[key] for key in call_col]
		data_chunks = list()
		with session_scope(self.Session) as session:
			for i in communes_liste:
				new = i.split('(')
				if len(new) > 2:
					return 'Problem in commune name'
				new[0] = new[0].strip(' ')
				new[-1] = new[-1].strip('( )')
				if 'Département entier' in new[0]:
					iter_stm = select(*ref_to_cols).where(User_france2017.Code_du_département.in_([new[-1]]))
					data = session.execute(iter_stm).all()
					data_chunks.extend(data)
					continue
				deps_communes.append(new)
				iter_stm = select(*ref_to_cols).where(
					User_france2017.Libellé_de_la_commune.in_([new[0]]),
					User_france2017.Code_du_département.in_([new[-1]]),
				)
				data = session.execute(iter_stm).all()
				data_chunks.extend(data)

		list_data = [list(row) for row in data_chunks]
		dict_data = self.create_dict_for_map(list_data, call_col)
		res = KeplerGl(height=500, data={"data_1": dict_data}, config=dbmapconfig)
		return res


class Queries_france2022(Table_queries):
	def __init__(self, table_connection, france_metropole_static_html):
		super().__init__(table_connection=table_connection, france_metropole_static_html=france_metropole_static_html)
		self.user = User_france2022
		self.table_name = 'france_pres_2022'
		self.define_mapper_france()

	def query_francemetropole(self):
		call_col = [
			'longitude',
			'latitude',
			'Libellé_du_département',
			'Libellé_de_la_commune',
			'Pourcentage_Abstentions',
			'Inscrits',
			'Abstentions',
			'Adresse_complète',
		]
		ref_to_cols = [User_france2022.__dict__[key] for key in call_col]
		iter_stm = select(*ref_to_cols)
		with session_scope(self.Session) as session:
			data = session.execute(iter_stm).all()
		list_data = [list(row) for row in data]
		dict_data = self.create_dict_for_map(list_data, call_col)
		res = KeplerGl(height=500, data={"data_1": dict_data}, config=dbmapconfig)
		return res

	def add_paris(self, df):
		# paris_with_coords = pd.read_csv(self.path_paris)
		# keep_columns = ['longitude', 'latitude', 'Code du département', 'Libellé du département',
		# 				'Libellé de la commune', '% Abs/Ins', 'Inscrits', 'Abstentions', 'geo_adresse']
		# paris_keep_columns = paris_with_coords[keep_columns]
		# renamed_cols = {'geo_adresse': 'Adresse complète'}
		# paris_keep_columns.rename(columns=renamed_cols, inplace=True)
		# paris_keep_columns['Code du département'] = paris_keep_columns['Code du département'].apply(lambda x: str(x))
		# paris_keep_columns = self.create_denomination_complete(paris_keep_columns)
		# df = df.append(paris_keep_columns)
		return df

	def query_all_departements(self):
		def dep_val(denomination):
			code_dep = denomination.strip(')').split('(')[-1][-2:]
			return code_dep

		def int_dep_val(denomination):
			code_dep = int(denomination.strip(')').split('(')[-1][-2:])
			return code_dep

		with session_scope(self.Session) as session:
			query_denomination_complete = session.query(distinct(User_france2022.dénomination_complète)).all()
		logging.info(f'RAW query DISTINCT denomination complete IS {query_denomination_complete}')
		all_departements = [row[0].strip(' ') for row in query_denomination_complete]
		logging.info(f'LIST all_departements is {all_departements}')
		metropole = [dep for dep in all_departements if dep_val(dep).isdigit() and dep_val(dep) != '97']
		logging.info(f'LIST metropole is {metropole}')
		corse = [dep for dep in all_departements if dep not in metropole]
		logging.info(f'LIST corse is {corse}')

		metropole.sort(key=int_dep_val)
		logging.info(f'AFTER sort LIST metropole is {metropole}')
		return metropole

	def query_liste_communes(self, departements) -> dict:
		# create dictionary with all communes for entered departements
		resu = {}
		with session_scope(self.Session) as session:
			for i in departements:
				dep = i.strip(' ').split(' ')
				query = session.query(User_france2022.Libellé_de_la_commune).filter(
					User_france2022.dénomination_complète == f"{i}"
				).distinct()  # Beware of f"{i} " with trailing space
				communes = [row[0] for row in query.all()]
				communes.sort()
				communes = [name + ' ' + dep[1] for name in communes]
				communes.insert(0, "Département entier {}".format(dep[1]))
				resu[i] = communes
		return resu

	def generate_kepler_map(self, communes_liste):
		deps_communes = list()
		call_col = [
			'longitude',
			'latitude',
			'Libellé_du_département',
			'Libellé_de_la_commune',
			'Pourcentage_Abstentions',
			'Inscrits',
			'Abstentions',
			'Adresse_complète',
		]
		ref_to_cols = [User_france2022.__dict__[key] for key in call_col]
		data_chunks = list()
		with session_scope(self.Session) as session:
			for i in communes_liste:
				new = i.split('(')
				if len(new) > 2:
					return 'Problem in commune name'
				new[0] = new[0].strip(' ')
				new[-1] = new[-1].strip('( )')
				if 'Département entier' in new[0]:
					iter_stm = select(*ref_to_cols).where(User_france2022.Code_du_département.in_([new[-1]]))
					data = session.execute(iter_stm).all()
					data_chunks.extend(data)
					continue
				deps_communes.append(new)
				iter_stm = select(*ref_to_cols).where(
					User_france2022.Libellé_de_la_commune.in_([new[0]]),
					User_france2022.Code_du_département.in_([new[-1]]),
				)
				data = session.execute(iter_stm).all()
				data_chunks.extend(data)

		list_data = [list(row) for row in data_chunks]
		dict_data = self.create_dict_for_map(list_data, call_col)
		res = KeplerGl(height=500, data={"data_1": dict_data}, config=dbmapconfig)
		return res


query_france2017 = Queries_france2017(table_connection=table_connection, france_metropole_static_html=configurations['france_metropole_static_html'])
query_france2022 = Queries_france2022(table_connection=table_connection, france_metropole_static_html=configurations['france_metropole_static_html'])
