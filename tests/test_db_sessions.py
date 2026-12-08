import pytest
from sqlalchemy import Column, Integer, String, create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import declarative_base, sessionmaker

from db_connections import session_scope


def test_query_failure_does_not_poison_later_session():
	'''
	After some time that the webapp is runnning on a server, an http get endpoint trigerring a database query
	will lead this error
	sqlalchemy.exc.PendingRollbackError: Can't reconnect until invalid transaction is rolled back. 
	Please rollback() fully before proceeding (Background on this error at: https://sqlalche.me/e/20/8s2b)
	'''
	engine = create_engine("sqlite://")
	base = declarative_base()

	class Record(base):
		__tablename__ = "records"

		id = Column(Integer, primary_key=True)
		value = Column(String, unique=True)

	base.metadata.create_all(engine)
	session_factory = sessionmaker(bind=engine)
	sessions = []

	try:
		with pytest.raises(IntegrityError):
			with session_scope(session_factory) as session:
				sessions.append(session)
				session.add(Record(value="duplicate"))
				session.flush()
				session.add(Record(value="duplicate"))
				session.flush()

		with session_scope(session_factory) as session:
			sessions.append(session)
			assert session.query(Record).count() == 0

		assert sessions[0] is not sessions[1]
	finally:
		engine.dispose()
